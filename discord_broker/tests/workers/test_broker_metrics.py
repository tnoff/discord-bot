'''Tests for BrokerMetrics — the standalone broker's Redis-state metrics poller.'''
import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from discord_broker.workers.broker_metrics import BrokerMetrics
from discord_core.utils.queue_depth import HeadAges
from testing.pod_state_support import clean_pod_state, oldest_wait_of, queue_depth_of  # pylint: disable=unused-import


def _metrics(depth=0, entries=None, bundles=0, head=None):
    result_queue = MagicMock()
    result_queue.depth = AsyncMock(return_value=depth)
    result_queue.head = AsyncMock(return_value=head)
    registry = MagicMock()
    registry.all_entries = AsyncMock(return_value=entries if entries is not None else [])
    registry.all_bundles = AsyncMock(return_value=[{}] * bundles)
    return BrokerMetrics(result_queue, registry), result_queue, registry


def _zone_map(observations):
    return {o.attributes['zone']: o.value for o in observations}


@pytest.mark.asyncio
class TestOldestWait:
    async def test_the_oldest_wait_is_how_long_the_head_result_has_been_watched(self):
        '''The result list stores no queue time: a head that stays is waiting, and a new head starts again.'''
        now = [100.0]
        bm, result_queue, _ = _metrics(depth=2, head='result-a')
        bm._head_ages = HeadAges(lambda: now[0])  # pylint: disable=protected-access
        assert oldest_wait_of('download_result') == 0.0
        await bm.refresh()
        now[0] += 45
        await bm.refresh()
        assert oldest_wait_of('download_result') == 45.0
        result_queue.head = AsyncMock(return_value='result-b')
        await bm.refresh()
        assert oldest_wait_of('download_result') == 0.0

    async def test_an_empty_queue_has_no_wait(self):
        bm, _, _ = _metrics(depth=0, head=None)
        await bm.refresh()
        assert oldest_wait_of('download_result') == 0.0


class TestObservations:
    def test_queue_depth_defaults_to_zero(self):
        _metrics()
        assert queue_depth_of('download_result') == 0

    def test_entry_observations_report_known_zones_as_zero(self):
        '''Known zones are always emitted (as 0) so a drop is visible, not absent.'''
        bm, _, _ = _metrics()
        assert _zone_map(bm.entry_observations(None)) == {
            'in_flight': 0, 'available': 0, 'checked_out': 0}

    def test_bundle_observation_defaults_to_zero(self):
        bm, _, _ = _metrics()
        (obs,) = bm.bundle_observations(None)
        assert obs.value == 0


@pytest.mark.asyncio
@pytest.mark.asyncio
class TestRefresh:
    async def test_refresh_populates_all_gauges(self):
        entries = [{'zone': 'available'}, {'zone': 'available'}, {'zone': 'checked_out'}]
        bm, _, _ = _metrics(depth=5, entries=entries, bundles=2)
        await bm.refresh()
        assert queue_depth_of('download_result') == 5
        assert _zone_map(bm.entry_observations(None)) == {
            'in_flight': 0, 'available': 2, 'checked_out': 1}
        assert bm.bundle_observations(None)[0].value == 2

    async def test_refresh_counts_extra_and_missing_zones(self):
        '''Unknown/missing zones are tallied alongside the always-present known zones.'''
        bm, _, _ = _metrics(entries=[{'zone': 'weird'}, {}])
        await bm.refresh()
        zones = _zone_map(bm.entry_observations(None))
        assert zones['available'] == 0 and zones['checked_out'] == 0
        assert zones['weird'] == 1 and zones['unknown'] == 1


@pytest.mark.asyncio
class TestRun:
    async def test_run_refreshes_then_stops(self):
        bm, result_queue, _ = _metrics()
        stop = asyncio.Event()

        async def _depth_then_stop():
            stop.set()
            return 0

        result_queue.depth = AsyncMock(side_effect=_depth_then_stop)
        await asyncio.wait_for(bm.run(stop, interval=0.01), timeout=2.0)
        assert result_queue.depth.await_count == 1

    async def test_run_survives_refresh_error_and_keeps_looping(self):
        '''A Redis error in refresh is logged and the loop continues to the next tick.'''
        bm, result_queue, _ = _metrics()
        stop = asyncio.Event()
        calls = {'n': 0}

        async def _flaky_depth():
            calls['n'] += 1
            if calls['n'] == 1:
                raise ConnectionError('redis down')
            stop.set()
            return 0

        result_queue.depth = AsyncMock(side_effect=_flaky_depth)
        await asyncio.wait_for(bm.run(stop, interval=0.01), timeout=2.0)
        assert calls['n'] == 2  # errored first tick, recovered on the second
