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


def test_begin_exports_the_phase_under_the_pod_name_and_registers_the_gauge_once(mocker):
    register = mocker.patch.object(pod_lifecycle, 'create_observable_gauge')
    lifecycle = PodLifecycle()
    lifecycle.begin('search')
    lifecycle.begin('search')
    assert [call.args[1] for call in register.call_args_list] == [MetricNaming.POD_LIFECYCLE_PHASE.value]
    assert [call.args[2].__self__ for call in register.call_args_list] == [lifecycle]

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


def test_a_pods_name_is_its_service_name_without_the_prefix():
    '''The ``pod`` label and the ``job`` label spell a pod the same way, so no query translates between them.'''
    assert {pod.value: pod.service_name for pod in PodName} == {
        'gateway': 'discord-gateway', 'commands': 'discord-commands', 'broker': 'discord-broker',
        'dispatcher': 'discord-dispatcher', 'downloader': 'discord-downloader', 'search': 'discord-search',
        'db': 'discord-db'}
