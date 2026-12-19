import logging

import pytest

from discord_core.utils import pod_lifecycle
from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.otel import AttributeNaming, MetricNaming
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE, Phase, PodLifecycle, PodName


def test_phases_are_numbered_in_the_order_a_pod_passes_through_them():
    assert [phase.name for phase in sorted(Phase)] == ['STARTING', 'RUNNING', 'DRAINING', 'CLOSING', 'STOPPED']
    assert [int(phase) for phase in sorted(Phase)] == [0, 1, 2, 3, 4]


def test_a_new_pod_is_starting_and_moves_forward_through_every_phase(caplog):
    lifecycle = PodLifecycle()
    assert lifecycle.phase == Phase.STARTING
    with caplog.at_level(logging.INFO, logger=pod_lifecycle.logger.name):
        moved = [lifecycle.advance(phase) for phase in (Phase.RUNNING, Phase.DRAINING, Phase.CLOSING, Phase.STOPPED)]
    assert moved == [Phase.RUNNING, Phase.DRAINING, Phase.CLOSING, Phase.STOPPED]
    assert [record.getMessage() for record in caplog.records] == [
        'Lifecycle :: STARTING -> RUNNING', 'Lifecycle :: RUNNING -> DRAINING',
        'Lifecycle :: DRAINING -> CLOSING', 'Lifecycle :: CLOSING -> STOPPED']


def test_a_phase_can_be_skipped_when_a_pod_has_nothing_to_do_in_it():
    lifecycle = PodLifecycle()
    assert lifecycle.advance(Phase.CLOSING) == Phase.CLOSING


def test_asking_for_the_phase_the_pod_is_in_does_nothing(caplog):
    lifecycle = PodLifecycle()
    lifecycle.advance(Phase.DRAINING)
    caplog.clear()
    with caplog.at_level(logging.INFO, logger=pod_lifecycle.logger.name):
        assert lifecycle.advance(Phase.DRAINING) == Phase.DRAINING
    assert not caplog.records


@pytest.mark.parametrize('now,earlier', [
    (Phase.RUNNING, Phase.STARTING), (Phase.DRAINING, Phase.RUNNING),
    (Phase.CLOSING, Phase.DRAINING), (Phase.STOPPED, Phase.RUNNING)])
def test_a_pod_cannot_go_back_to_an_earlier_phase(now, earlier):
    lifecycle = PodLifecycle()
    lifecycle.advance(now)
    with pytest.raises(ValueError, match=f'cannot go back from {now.name} to {earlier.name}'):
        lifecycle.advance(earlier)
    assert lifecycle.phase == now


def test_draining_is_true_from_draining_on():
    lifecycle = PodLifecycle()
    seen = []
    for phase in Phase:
        lifecycle.advance(phase)
        seen.append(lifecycle.draining)
    assert seen == [False, False, True, True, True]


def test_begun_says_whether_the_pod_opted_in(mocker):
    mocker.patch.object(pod_lifecycle, 'create_observable_gauge')
    lifecycle = PodLifecycle()
    assert not lifecycle.begun
    lifecycle.begin('db')
    assert lifecycle.begun


def test_a_pod_that_never_began_is_ready_until_it_drains():
    lifecycle = PodLifecycle()
    seen = []
    for phase in Phase:
        lifecycle.advance(phase)
        seen.append(lifecycle.ready)
    assert seen == [True, True, False, False, False]


def test_a_pod_that_began_is_ready_only_while_running():
    lifecycle = PodLifecycle()
    lifecycle.begin('downloader')
    seen = []
    for phase in Phase:
        lifecycle.advance(phase)
        seen.append(lifecycle.ready)
    assert seen == [False, True, False, False, False]


def test_begin_exports_the_phase_under_the_pod_name_and_registers_the_gauges_once(mocker):
    register = mocker.patch.object(pod_lifecycle, 'create_observable_gauge')
    lifecycle = PodLifecycle()
    lifecycle.begin('search')
    lifecycle.begin('search')
    assert [call.args[1] for call in register.call_args_list] == [
        MetricNaming.POD_LIFECYCLE_PHASE.value, MetricNaming.POD_LIFECYCLE_DRAIN_SECONDS.value]
    assert [call.args[2].__self__ for call in register.call_args_list] == [lifecycle, lifecycle]

    lifecycle.advance(Phase.DRAINING)
    [observation] = lifecycle.observations()
    assert observation.value == 2
    assert observation.attributes == {AttributeNaming.POD.value: 'search'}


def test_nothing_is_exported_until_the_pod_has_a_name():
    assert not PodLifecycle().observations()


def test_reset_returns_to_starting_and_unnamed(mocker):
    mocker.patch.object(pod_lifecycle, 'create_observable_gauge')
    lifecycle = PodLifecycle()
    lifecycle.begin('db')
    lifecycle.advance(Phase.STOPPED)
    lifecycle.reset()
    assert lifecycle.phase == Phase.STARTING
    assert not lifecycle.observations()
    assert lifecycle.ready


def test_the_process_wide_lifecycle_starts_fresh_for_each_test():
    # The root conftest resets it, so a test that drains it does not leave the next one not-ready
    assert POD_LIFECYCLE.phase == Phase.STARTING
    assert POD_LIFECYCLE.ready


def test_reaching_draining_makes_every_loop_read_as_stopped_and_reset_undoes_it():
    lifecycle = PodLifecycle()
    LOOP_HEALTH.register('consumer')
    assert not LOOP_HEALTH.draining
    lifecycle.advance(Phase.RUNNING)
    assert not LOOP_HEALTH.draining
    lifecycle.advance(Phase.DRAINING)
    assert LOOP_HEALTH.draining
    assert LOOP_HEALTH.snapshot() == {'consumer': 'stopped'}
    # Later phases, and asking again, leave it set
    lifecycle.advance(Phase.CLOSING)
    assert LOOP_HEALTH.draining
    lifecycle.reset()
    assert not LOOP_HEALTH.draining


def test_skipping_straight_to_closing_also_drains_the_loops():
    PodLifecycle().advance(Phase.CLOSING)
    assert LOOP_HEALTH.draining


def test_drain_seconds_run_from_draining_until_stopped_and_then_hold(mocker):
    mocker.patch.object(pod_lifecycle, 'create_observable_gauge')
    clock = mocker.patch.object(pod_lifecycle.time, 'monotonic', side_effect=[100.0, 130.0, 140.0, 190.0])
    lifecycle = PodLifecycle()
    lifecycle.begin('downloader')
    lifecycle.advance(Phase.RUNNING)
    assert not lifecycle.drain_observations()  # nothing before DRAINING

    lifecycle.advance(Phase.DRAINING)  # 100.0
    [so_far] = lifecycle.drain_observations()  # 130.0
    assert so_far.value == 30.0
    assert so_far.attributes == {AttributeNaming.POD.value: 'downloader'}

    lifecycle.advance(Phase.CLOSING)  # a later phase does not restart the clock
    lifecycle.advance(Phase.STOPPED)  # 140.0
    [whole] = lifecycle.drain_observations()
    assert whole.value == 40.0
    assert lifecycle.drain_observations()[0].value == 40.0  # held: the last export is the whole drain
    assert clock.call_count == 3


def test_skipping_straight_to_stopped_still_times_the_drain(mocker):
    mocker.patch.object(pod_lifecycle.time, 'monotonic', side_effect=[5.0, 5.0])
    lifecycle = PodLifecycle()
    lifecycle._pod = 'db'  # pylint: disable=protected-access
    lifecycle.advance(Phase.STOPPED)
    assert lifecycle.drain_observations()[0].value == 0.0


def test_drain_seconds_are_not_exported_for_an_unnamed_pod_and_reset_clears_them(mocker):
    mocker.patch.object(pod_lifecycle, 'create_observable_gauge')
    lifecycle = PodLifecycle()
    lifecycle.advance(Phase.DRAINING)
    assert not lifecycle.drain_observations()  # never begun: no name to file it under
    lifecycle.begin('db')
    assert lifecycle.drain_observations()
    lifecycle.reset()
    lifecycle.begin('db')
    assert not lifecycle.drain_observations()


def test_a_pods_name_is_its_service_name_without_the_prefix():
    '''The ``pod`` label and the ``job`` label spell a pod the same way, so no query translates between them.'''
    assert {pod.value: pod.service_name for pod in PodName} == {
        'gateway': 'discord-gateway', 'commands': 'discord-commands', 'broker': 'discord-broker',
        'dispatcher': 'discord-dispatcher', 'downloader': 'discord-downloader', 'search': 'discord-search',
        'db': 'discord-db'}
