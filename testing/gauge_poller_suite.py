'''
The tests the queue-worker gauge pollers share.

DownloadMetrics and SearchMetrics poll a worker's ``status_snapshot()`` and publish the pod's queue on the shared
queue gauges. A pod's test module subclasses ``GaugePollerSuite`` and sets ``metrics_cls`` and ``queue``.

Test names here must not be exactly 40 characters long: trufflehog's Lob detector matches
`test_` + 35 chars, the shape of a Lob test API key, and fails pr-check:secrets.
'''
import asyncio
from unittest.mock import AsyncMock

import pytest

from testing.queue_status import status_snapshot


class GaugePollerSuite:
    '''Cases every queue-worker gauge poller must pass.

    Not collected itself; a subclass in a ``test_*`` module supplies the attributes below.
    '''
    metrics_cls: type
    # The queue name the pod's depth is published under.
    queue = ''

    def make_metrics(self, snapshot=None):
        '''A poller over a worker with a stubbed status_snapshot.'''
        worker = AsyncMock()
        worker.status_snapshot = AsyncMock(return_value=snapshot or status_snapshot())
        return self.metrics_cls(worker)

    @pytest.mark.asyncio
    async def test_refresh_reports_the_summed_depth_on_the_shared_gauge(self, monkeypatch):
        '''refresh() sums queue depth across guilds into the pod's queue_depth series.'''
        published = {}
        monkeypatch.setattr('discord_core.workers.queue_metrics.publish_queue_depth',
                            lambda queue, states, _oldest=None: published.setdefault(queue, states))
        metrics = self.make_metrics(status_snapshot(queue_sizes={'7': 3, '12': 1}, backoff=42, failure_count=5))
        await metrics.refresh()
        assert published[self.queue]() == {'waiting': 4}

    @pytest.mark.asyncio
    async def test_refresh_treats_a_none_backoff_as_closed(self, caplog):
        '''A None backoff (no active window) is not logged as open.'''
        metrics = self.make_metrics(status_snapshot(backoff=None))
        with caplog.at_level('INFO'):
            await metrics.refresh()
        assert 'backoff window' not in caplog.text

    @pytest.mark.asyncio
    async def test_run_refreshes_then_exits_when_stopped(self, mocker):
        '''run() refreshes at least once and exits once stop_event is set.'''
        metrics = self.make_metrics()
        stop = asyncio.Event()

        async def _refresh_then_stop():
            stop.set()

        refresh_mock = mocker.patch.object(metrics, 'refresh', side_effect=_refresh_then_stop)
        await metrics.run(stop, interval=0.01)
        refresh_mock.assert_awaited()

    @pytest.mark.asyncio
    async def test_run_guards_refresh_errors(self, mocker):
        '''A refresh exception is swallowed so the poller keeps running.'''
        metrics = self.make_metrics()
        stop = asyncio.Event()
        calls = {'n': 0}

        async def _boom():
            calls['n'] += 1
            if calls['n'] == 1:
                raise RuntimeError('redis blip')
            stop.set()

        mocker.patch.object(metrics, 'refresh', side_effect=_boom)
        await metrics.run(stop, interval=0.001)   # must not raise
        assert calls['n'] == 2
