'''Tests for the per-loop health registry that drives heartbeats and probes.'''
import asyncio

import pytest

from discord_core.utils.loop_health import (DEFAULT_STALE_AFTER_SECONDS, health_aware_queue_get,
                                           heartbeat_observation_value, LOOP_HEALTH, LoopHealth,
                                           LoopHealthRegistry, LoopStatus)


class FakeClock:
    '''Manually advanced monotonic clock so staleness is tested without sleeping.'''
    def __init__(self, now: float = 1000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        '''Move the clock forward.'''
        self.now += seconds


def test_starts_healthy_with_a_full_grace_window():
    # Startup grace: a loop that has never run yet is healthy for its whole
    # window. Without this a slow boot (or bot.wait_until_ready) would fail the
    # liveness probe and restart the pod before the loop ever got going.
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    assert health.is_healthy
    clock.advance(59)
    assert health.is_healthy


def test_goes_stalled_only_after_the_window_with_no_success():
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    clock.advance(61)
    assert not health.is_healthy
    assert health.status == LoopStatus.STALLED


def test_errors_alone_do_not_make_a_loop_unhealthy():
    # The whole point of the rework: five quick errors against a peer that is
    # still rolling is a blip, not a wedge. Only time decides.
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    for _ in range(50):
        health.record_error()
        clock.advance(0.1)
    assert health.is_healthy
    assert health.consecutive_errors == 50


def test_success_rearms_the_window_and_clears_the_error_count():
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    health.record_error()
    clock.advance(59)
    health.record_success()
    clock.advance(59)
    assert health.is_healthy  # window restarted from the success
    assert health.consecutive_errors == 0


def test_a_stalled_loop_recovers_when_work_succeeds_again():
    # Self-healing is the behaviour the old give-up rule made impossible.
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    clock.advance(61)
    assert not health.is_healthy
    health.record_success()
    assert health.is_healthy


def test_stopped_loops_are_healthy_so_draining_pods_are_not_killed():
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    health.mark_stopped()
    clock.advance(600)
    assert health.status == LoopStatus.STOPPED
    assert health.is_healthy


def test_mark_running_rearms_a_stalled_loop():
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    clock.advance(61)
    health.mark_running()
    assert health.is_healthy


def test_seconds_since_success_reports_the_gap():
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    clock.advance(12)
    assert health.seconds_since_success == 12


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------

def test_empty_registry_is_healthy():
    # A process with no background loops can't have a wedged one.
    registry = LoopHealthRegistry()
    assert registry.is_healthy
    assert registry.snapshot() == {}


def test_registry_reports_unhealthy_when_any_loop_stalls():
    clock = FakeClock()
    registry = LoopHealthRegistry()
    registry.register('fast', time_func=clock)
    stalled = registry.register('slow', stale_after_seconds=10, time_func=clock)
    clock.advance(11)
    assert not registry.is_healthy
    assert registry.stalled_names() == ['slow']
    assert registry.snapshot() == {'fast': LoopStatus.OK, 'slow': LoopStatus.STALLED}
    stalled.record_success()
    assert registry.is_healthy


def test_reregistering_rearms_instead_of_duplicating():
    # cog_load after cog_unload must not orphan the old entry at 'stopped'.
    registry = LoopHealthRegistry()
    first = registry.register('loop')
    first.mark_stopped()
    second = registry.register('loop')
    assert first is second
    assert second.status == LoopStatus.OK
    assert list(registry.snapshot()) == ['loop']


def test_configure_updates_unpinned_windows_only():
    # A loop whose window was sized for its own cadence keeps it; generic loops
    # follow the process-wide setting.
    registry = LoopHealthRegistry()
    generic = registry.register('generic')
    pinned = registry.register('pinned', stale_after_seconds=42)
    registry.configure(900)
    assert generic.stale_after_seconds == 900
    assert pinned.stale_after_seconds == 42
    assert registry.register('later').stale_after_seconds == 900


def test_register_for_interval_scales_with_the_loops_cadence():
    registry = LoopHealthRegistry()
    # Fast loop: the process default already dwarfs the cadence
    assert registry.register_for_interval('fast', 1.0).stale_after_seconds == DEFAULT_STALE_AFTER_SECONDS
    # Slow producer: must be allowed to miss a few scheduled runs, not be judged
    # by a window built for a sub-second poller
    assert registry.register_for_interval('slow', 600.0).stale_after_seconds == 1800.0


def test_unregister_drops_the_series():
    registry = LoopHealthRegistry()
    registry.register('loop')
    registry.unregister('loop')
    assert registry.snapshot() == {}
    registry.unregister('never-existed')  # no KeyError


def test_registry_mark_stopped_excludes_named_loops_and_ignores_the_rest():
    # cog_unload / stop name the loops they cancelled; a draining pod must not
    # fail its own liveness probe, and a name that never registered here (a loop
    # this deployment mode doesn't run) must be silently ignored, not raise.
    clock = FakeClock()
    registry = LoopHealthRegistry()
    stopped = registry.register('draining', time_func=clock)
    running = registry.register('busy', time_func=clock)
    registry.mark_stopped('draining', 'never-existed')  # no KeyError on the stranger
    assert stopped.status == LoopStatus.STOPPED
    assert running.status == LoopStatus.OK
    assert registry.is_healthy


def test_reset_restores_the_default_window():
    registry = LoopHealthRegistry()
    registry.configure(5)
    registry.register('loop')
    registry.reset()
    assert registry.snapshot() == {}
    assert registry.register('loop').stale_after_seconds == DEFAULT_STALE_AFTER_SECONDS


# ---------------------------------------------------------------------------
# Heartbeat value
# ---------------------------------------------------------------------------

def test_heartbeat_value_is_none_for_unregistered_loops():
    # Emit nothing rather than a permanent 0 for a loop that doesn't run here.
    assert heartbeat_observation_value('never-registered') is None


def test_heartbeat_value_follows_health():
    clock = FakeClock()
    health = LOOP_HEALTH.register('loop', stale_after_seconds=60, time_func=clock)
    assert heartbeat_observation_value('loop') == 1
    clock.advance(61)
    assert heartbeat_observation_value('loop') == 0
    health.record_success()
    assert heartbeat_observation_value('loop') == 1


# ---------------------------------------------------------------------------
# Idle-safe queue get
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_health_aware_queue_get_returns_the_item():
    queue: asyncio.Queue = asyncio.Queue()
    health = LoopHealth('loop', stale_after_seconds=60)
    await queue.put('item')
    assert await health_aware_queue_get(queue, health, idle_timeout=0.01) == 'item'


@pytest.mark.asyncio
async def test_health_aware_queue_get_rearms_while_idle():
    # A consumer parked on an empty queue is doing its job. Without the re-arm
    # it would drift into 'stalled' during any quiet period and — with the
    # liveness probe reading this — get its own pod restarted.
    queue: asyncio.Queue = asyncio.Queue()
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    getter = asyncio.get_event_loop().create_task(
        health_aware_queue_get(queue, health, idle_timeout=0.01)
    )
    await asyncio.sleep(0.05)  # several idle timeouts elapse
    clock.advance(59)
    assert health.is_healthy
    await queue.put('item')
    assert await getter == 'item'


@pytest.mark.asyncio
async def test_health_aware_queue_get_does_not_drop_items_on_idle_timeout():
    # The re-arm cancels a pending Queue.get every idle_timeout; an item put
    # concurrently must still be delivered, not swallowed.
    queue: asyncio.Queue = asyncio.Queue()
    health = LoopHealth('loop', stale_after_seconds=60)
    received = []

    async def consume():
        for _ in range(5):
            received.append(await health_aware_queue_get(queue, health, idle_timeout=0.001))

    consumer = asyncio.get_event_loop().create_task(consume())
    for index in range(5):
        await asyncio.sleep(0.002)
        await queue.put(index)
    await asyncio.wait_for(consumer, timeout=2)
    assert received == [0, 1, 2, 3, 4]


def test_peer_unavailable_rearms_the_window_without_being_a_success():
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    clock.advance(50)
    health.record_peer_unavailable()
    clock.advance(50)
    assert health.is_healthy
    assert health.seconds_since_success == 100
    assert health.consecutive_errors == 1
    assert health.peer_unavailable_count == 1


def test_a_loop_failing_for_another_reason_still_goes_stalled():
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    health.record_peer_unavailable()
    clock.advance(61)
    health.record_error()
    assert not health.is_healthy


def test_success_and_restart_clear_the_peer_unavailable_count():
    clock = FakeClock()
    health = LoopHealth('loop', stale_after_seconds=60, time_func=clock)
    health.record_peer_unavailable()
    health.record_success()
    assert health.peer_unavailable_count == 0
    health.record_peer_unavailable()
    health.mark_running()
    assert health.peer_unavailable_count == 0


def test_a_draining_pod_reads_every_loop_as_stopped_however_stale_it_is():
    clock = FakeClock()
    registry = LoopHealthRegistry()
    slow = registry.register('slow', stale_after_seconds=10, time_func=clock)
    clock.advance(500)
    assert slow.status == LoopStatus.STALLED
    assert not registry.draining

    registry.set_draining(True)

    assert registry.draining
    assert slow.status == LoopStatus.STOPPED
    assert registry.is_healthy
    assert registry.snapshot() == {'slow': LoopStatus.STOPPED}
    assert registry.stalled_names() == []


def test_a_driver_finishing_its_last_item_cannot_undo_the_drain():
    # record_success clears a loop's own stopped mark; the pod-wide drain is not that mark
    clock = FakeClock()
    registry = LoopHealthRegistry()
    loop = registry.register('consumer', stale_after_seconds=10, time_func=clock)
    registry.set_draining(True)
    loop.record_success()
    clock.advance(500)
    assert loop.status == LoopStatus.STOPPED


def test_a_loop_registered_after_the_drain_began_is_stopped_too():
    registry = LoopHealthRegistry()
    registry.set_draining(True)
    assert registry.register('late').status == LoopStatus.STOPPED


def test_the_drain_ends_with_a_reset_and_with_set_draining_false():
    registry = LoopHealthRegistry()
    loop = registry.register('loop')
    registry.set_draining(True)
    registry.set_draining(False)
    assert loop.status == LoopStatus.OK
    registry.set_draining(True)
    registry.reset()
    assert not registry.draining


def test_the_heartbeat_gauge_and_the_probe_agree_through_a_long_drain():
    clock = FakeClock()
    LOOP_HEALTH.register('loop', stale_after_seconds=10, time_func=clock)
    clock.advance(500)
    assert heartbeat_observation_value('loop') == 0
    LOOP_HEALTH.set_draining(True)
    assert heartbeat_observation_value('loop') == 1
    assert LOOP_HEALTH.is_healthy


def test_a_loop_that_does_not_gate_is_judged_but_never_fails_the_probe_answers():
    '''It reports its real status on the gauge and in the payload, and the registry's probe answers skip it.'''
    clock = FakeClock()
    registry = LoopHealthRegistry()
    backup = registry.register_for_interval('backup', 600.0, time_func=clock, gating=False)
    core = registry.register('core', stale_after_seconds=60, time_func=clock)
    clock.advance(1801)
    core.record_success()
    assert backup.status == LoopStatus.STALLED
    assert not backup.is_healthy
    assert registry.snapshot() == {'backup': LoopStatus.STALLED, 'core': LoopStatus.OK}
    assert registry.is_healthy
    assert registry.stalled_names() == []


def test_a_gating_loop_beside_a_stalled_one_that_does_not_gate_still_fails_the_probe_answers():
    '''Not gating is per loop: only the loop that says so is left out.'''
    clock = FakeClock()
    registry = LoopHealthRegistry()
    registry.register('backup', stale_after_seconds=60, time_func=clock, gating=False)
    registry.register('core', stale_after_seconds=60, time_func=clock)
    clock.advance(61)
    assert not registry.is_healthy
    assert registry.stalled_names() == ['core']


def test_the_heartbeat_gauge_still_reads_a_non_gating_loop_as_down(monkeypatch):
    '''worker_healthy is what alerts on a loop that does not gate, so it must not hide it.'''
    clock = FakeClock()
    registry = LoopHealthRegistry()
    registry.register('backup', stale_after_seconds=60, time_func=clock, gating=False)
    monkeypatch.setattr('discord_core.utils.loop_health.LOOP_HEALTH', registry)
    assert heartbeat_observation_value('backup') == 1
    clock.advance(61)
    assert heartbeat_observation_value('backup') == 0
