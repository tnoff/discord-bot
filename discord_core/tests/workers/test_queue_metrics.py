'''Tests for the queue-depth gauge poller (QueueMetricsBase).'''
import asyncio
import logging

import pytest

from discord_core.workers.queue_metrics import DEFAULT_POLL_INTERVAL_SECONDS, QueueMetricsBase


class _Metrics(QueueMetricsBase):
    '''Concrete poller with a test-only queue name.'''
    QUEUE_NAME = 'qm-test-base'


class _Worker:
    '''Worker whose snapshots are scripted; an Exception entry is raised.'''

    def __init__(self, *snapshots):
        self.snapshots = list(snapshots)
        self.calls = 0

    async def status_snapshot(self):
        '''Return or raise the next scripted snapshot.'''
        self.calls += 1
        item = self.snapshots.pop(0) if len(self.snapshots) > 1 else self.snapshots[0]
        if isinstance(item, Exception):
            raise item
        return item


def _snapshot(sizes, backoff, failures):
    '''Build a status snapshot dict.'''
    return {'failure_summary': '', 'failure_count': failures,
            'backoff_seconds_remaining': backoff, 'queue_sizes': sizes}


@pytest.fixture(name='published')
def fixture_published(monkeypatch):
    '''What the poller publishes on the shared queue gauges, by queue name.'''
    published = {}
    monkeypatch.setattr('discord_core.workers.queue_metrics.publish_queue_depth',
                        lambda queue, states, oldest=None: published.update({queue: (states, oldest)}))
    return published


@pytest.mark.asyncio
async def test_refresh_sums_depth_across_guilds(published):
    '''Depth is summed across guilds, and reads 0 before the first refresh.'''
    metrics = _Metrics(_Worker(_snapshot({'1': 2, '2': 5}, 30, 4)))
    assert published['qm-test-base'][0]() == {'waiting': 0}
    await metrics.refresh()
    assert published['qm-test-base'][0]() == {'waiting': 7}


@pytest.mark.asyncio
async def test_the_backoff_is_logged_when_it_opens_and_closes_not_each_poll(caplog):
    '''The window is a log line, once at each edge, instead of a gauge.'''
    metrics = _Metrics(_Worker(_snapshot({}, 30, 0), _snapshot({}, 20, 0), _snapshot({}, None, 0)))
    with caplog.at_level(logging.INFO):
        for _ in range(3):
            await metrics.refresh()
    assert caplog.text.count('backoff window open, 30 seconds remaining') == 1
    assert caplog.text.count('backoff window closed') == 1
    assert '20 seconds' not in caplog.text


@pytest.mark.asyncio
async def test_refresh_propagates_errors():
    '''refresh itself raises; keeping last values is run()'s job.'''
    metrics = _Metrics(_Worker(RuntimeError('redis down')))
    with pytest.raises(RuntimeError, match='redis down'):
        await metrics.refresh()


@pytest.mark.asyncio
async def test_run_returns_immediately_when_already_stopped():
    '''A pre-set stop event means the worker is never polled.'''
    worker = _Worker(_snapshot({}, None, 0))
    stop = asyncio.Event()
    stop.set()
    await _Metrics(worker).run(stop)
    assert worker.calls == 0


@pytest.mark.asyncio
async def test_run_polls_each_interval_until_stopped(published):
    '''run keeps refreshing on every tick and exits once the event is set.'''
    worker = _Worker(_snapshot({'1': 3}, None, 1))
    metrics = _Metrics(worker)
    stop = asyncio.Event()
    task = asyncio.create_task(metrics.run(stop, interval=0.01))
    while worker.calls < 3:
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, timeout=2)
    assert published['qm-test-base'][0]() == {'waiting': 3}


@pytest.mark.asyncio
async def test_run_stop_is_prompt_with_long_interval():
    '''Setting the stop event interrupts the inter-tick wait.'''
    worker = _Worker(_snapshot({}, None, 0))
    stop = asyncio.Event()
    task = asyncio.create_task(_Metrics(worker).run(stop, interval=60))
    while worker.calls < 1:
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, timeout=2)
    assert worker.calls == 1


@pytest.mark.asyncio
async def test_run_keeps_last_values_on_failure(caplog, published):
    '''A failed refresh is logged and the previous gauge values stay.'''
    worker = _Worker(_snapshot({'1': 9}, 5, 2), RuntimeError('boom'))
    metrics = _Metrics(worker)
    stop = asyncio.Event()
    with caplog.at_level(logging.ERROR):
        task = asyncio.create_task(metrics.run(stop, interval=0.01))
        while worker.calls < 3:
            await asyncio.sleep(0.01)
        stop.set()
        await asyncio.wait_for(task, timeout=2)
    assert 'refresh failed; keeping last values' in caplog.text
    assert published['qm-test-base'][0]() == {'waiting': 9}


def test_default_interval_is_positive():
    '''The default polling interval is a sane positive number of seconds.'''
    assert DEFAULT_POLL_INTERVAL_SECONDS > 0


@pytest.mark.asyncio
async def test_the_oldest_wait_defaults_to_zero_and_a_pod_can_report_its_own(monkeypatch):
    '''refresh caches whatever ``oldest_wait_seconds`` returns; the base has nothing to say.'''
    published = {}
    monkeypatch.setattr('discord_core.workers.queue_metrics.publish_queue_depth',
                        lambda name, states, oldest=None: published.update(states=states, oldest=oldest))

    class _Reports(_Metrics):
        QUEUE_NAME = 'qm_test_queue'

        async def oldest_wait_seconds(self):
            return 42.0

    metrics = _Reports(_Worker(_snapshot({'1': 1}, None, 0)))
    assert published['oldest']() == 0.0
    await metrics.refresh()
    assert published['oldest']() == 42.0
    assert await _Metrics(_Worker(_snapshot({}, None, 0))).oldest_wait_seconds() == 0.0
