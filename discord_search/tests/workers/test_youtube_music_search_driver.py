'''
Tests for the shared YouTube-Music search loop body.

The driver is the one copy of the loop the cog and the search pod both run, so
these tests drive it directly against fakes rather than through either caller —
the cog-side integration is covered by tests/cogs/music/test_youtube_search_queue.py
and the pod-side wiring by tests/cli/test_search.py.
'''
import asyncio
from asyncio import QueueEmpty
from contextlib import asynccontextmanager

import pytest

from discord_core.cogs.music_helpers.common import SearchType
from discord_core.types.download import LifecycleEvent
from discord_core.types.media_request import MediaRequest
from discord_core.types.queue import PutsBlocked
from discord_core.types.search import SearchResult

from discord_search.utils.integrations.common import YOUTUBE_VIDEO_PREFIX

from discord_search.utils.integrations.youtube_music import YoutubeMusicRetryException
from discord_search.workers.youtube_music_search_driver import YoutubeMusicSearchDriver


def _media_request(guild_id=1234, search_string='test search') -> MediaRequest:
    '''Minimal MediaRequest for the search path.'''
    return MediaRequest(
        guild_id=guild_id,
        channel_id=4321,
        requester_name='tester',
        requester_id=99,
        search_result=SearchResult(search_type=SearchType.SEARCH,
                                   raw_search_string=search_string),
    )


class FakeSearchClient:
    '''Pop/resolve half of the search surface, scripted per test.'''
    def __init__(self, *, queued=None, resolve_result='video-id', resolve_error=None,
                 backoff_remaining=None, backoff_after_error=None):
        self.queued = list(queued or [])
        self.resolve_result = resolve_result
        self.resolve_error = resolve_error
        # Pre-armed window (a slice left over from an earlier iteration).
        self.backoff_seconds_remaining = backoff_remaining
        # What resolve() arms on a 429, mirroring the real worker: the window is a
        # side effect of the failing resolve, not a precondition of it.
        self.backoff_after_error = backoff_after_error
        self.backoff_waits = []
        self.submitted = []
        self.resolved = []
        self.dropped = []  # requests the reaper gives up on at the next reap
        self.events = []  # what happened, in order: reap, hold, resolve, release

    async def reap_claims(self, on_drop=None):
        '''Record that the loop looked for requests whose pod is gone, and hand back the dropped ones.'''
        self.events.append('reap')
        for media_request in self.dropped:
            await on_drop(media_request)
        return 0

    @asynccontextmanager
    async def holding(self, media_request):
        '''Record the request as held for the length of the body.'''
        self.events.append(('hold', media_request))
        try:
            yield
        finally:
            self.events.append('release')

    async def backoff_wait(self, shutdown_event, max_wait_seconds=None):
        '''Record the slice cap the driver asked for.'''
        self.backoff_waits.append((shutdown_event, max_wait_seconds))

    async def get_input_nowait(self):
        '''Pop the next scripted request, or raise QueueEmpty.'''
        if not self.queued:
            raise QueueEmpty('empty')
        return self.queued.pop(0)

    async def resolve(self, media_request):
        '''Return the scripted videoId, or raise the scripted 429.'''
        self.resolved.append(media_request)
        self.events.append('resolve')
        if self.resolve_error:
            self.backoff_seconds_remaining = self.backoff_after_error
            raise self.resolve_error
        return self.resolve_result

    async def submit(self, guild_id, media_request, priority=None):
        '''Record a re-enqueue.'''
        self.submitted.append((guild_id, media_request, priority))


class FakeTrackQueue:
    '''Captures the tracks put back as resolved.'''
    def __init__(self):
        self.resolved = []

    async def put_resolved(self, media_request):
        '''Record a resolved track.'''
        self.resolved.append(media_request)
        return True


class FakeBroker:
    '''Captures the lifecycle pushes; its track_queue captures the resolved tracks.'''
    def __init__(self):
        self.status_updates = []
        self.track_queue = FakeTrackQueue()

    async def update_request_status(self, uuid, update):
        '''Record a lifecycle transition.'''
        self.status_updates.append((uuid, update))


def _driver(search_client, broker, mocker, **kwargs):
    '''Build a driver with a mock logger.'''
    return YoutubeMusicSearchDriver(search_client, broker, broker.track_queue, mocker.Mock(), **kwargs)


@pytest.mark.asyncio
async def test_run_once_resolves_and_puts_the_track_back_on_the_track_queue(mocker):
    '''The happy path stamps the videoId and puts the resolved track back on the track queue.'''
    request = _media_request()
    client = FakeSearchClient(queued=[request])
    broker = FakeBroker()
    driver = _driver(client, broker, mocker)

    assert await driver.run_once(asyncio.Event()) is True

    assert client.resolved == [request]
    assert len(broker.track_queue.resolved) == 1
    resolved = broker.track_queue.resolved[0]
    assert resolved.uuid == request.uuid
    assert resolved.search_result.youtube_music_search_string == \
        f'{YOUTUBE_VIDEO_PREFIX}video-id'
    # A resolved search is not a lifecycle transition — the bot-side tail owns
    # what happens next.
    assert not broker.status_updates


@pytest.mark.asyncio
async def test_run_once_handles_no_match(mocker):
    '''A None resolution still puts the request back, without a videoId stamp.'''
    request = _media_request()
    client = FakeSearchClient(queued=[request], resolve_result=None)
    broker = FakeBroker()

    assert await _driver(client, broker, mocker).run_once(asyncio.Event()) is True

    assert len(broker.track_queue.resolved) == 1
    assert broker.track_queue.resolved[0].search_result.youtube_music_search_string is None


@pytest.mark.asyncio
async def test_run_once_waits_a_backoff_slice_before_popping(mocker):
    '''
    An open 429 window returns after ONE slice without popping.

    Popping first would hold the request in this process's memory for the whole
    window, and the Redis queue DELetes on pop — a restart mid-wait loses it.
    '''
    request = _media_request()
    client = FakeSearchClient(queued=[request], backoff_remaining=90)
    broker = FakeBroker()
    driver = _driver(client, broker, mocker, backoff_slice_seconds=30.0)
    stop_event = asyncio.Event()

    assert await driver.run_once(stop_event) is True

    assert client.backoff_waits == [(stop_event, 30.0)]
    # Requests whose pod died are still queued again while the window is open.
    assert client.events == ['reap']
    # Nothing popped or resolved: the request is still queued.
    assert client.queued == [request]
    assert not client.resolved
    assert not broker.track_queue.resolved


@pytest.mark.asyncio
async def test_run_once_idle_sleeps_when_queue_empty(mocker):
    '''An empty queue sleeps the idle backoff and reports a completed iteration.'''
    client = FakeSearchClient(queued=[])
    broker = FakeBroker()
    sleep_mock = mocker.patch('discord_search.workers.youtube_music_search_driver.asyncio.sleep',
                              new=mocker.AsyncMock())
    driver = _driver(client, broker, mocker, idle_sleep_seconds=0.25)

    assert await driver.run_once(asyncio.Event()) is True

    sleep_mock.assert_awaited_once_with(0.25)
    assert not broker.track_queue.resolved


@pytest.mark.asyncio
async def test_run_once_idle_waits_on_the_wake_hook_when_given_one(mocker):
    '''With an idle_wait hook an empty queue blocks on it, with the shutdown event, instead of sleeping.'''
    client = FakeSearchClient(queued=[])
    broker = FakeBroker()
    sleep_mock = mocker.patch('discord_search.workers.youtube_music_search_driver.asyncio.sleep',
                              new=mocker.AsyncMock())
    idle_wait = mocker.AsyncMock()
    driver = _driver(client, broker, mocker, idle_wait=idle_wait)
    shutdown = asyncio.Event()

    assert await driver.run_once(shutdown) is True

    idle_wait.assert_awaited_once_with(shutdown)
    sleep_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_run_once_retries_a_rate_limited_request(mocker):
    '''
    A 429 under the retry budget re-enqueues the request and pushes RETRY_SEARCH.

    The re-enqueue carries the guild's configured priority — a retry that dropped
    to the default bucket would quietly demote a prioritised guild's searches.
    '''
    request = _media_request(guild_id=42)
    client = FakeSearchClient(queued=[request],
                              resolve_error=YoutubeMusicRetryException('rate limited'),
                              backoff_after_error=60)
    broker = FakeBroker()
    driver = _driver(client, broker, mocker, max_retries=3, queue_priority={42: 5})

    assert await driver.run_once(asyncio.Event()) is False

    assert client.submitted == [(42, request, 5)]
    assert request.youtube_music_retry_information.retry_count == 1
    assert len(broker.status_updates) == 1
    _, update = broker.status_updates[0]
    assert update.event == LifecycleEvent.RETRY_SEARCH
    assert update.backoff_seconds == 60
    assert update.retry_count == 1
    # The budget rides along with the count: the broker renders "attempt N/M"
    # from its own config file, so a driver that sends only N leaves the M to
    # whatever that other file happens to say.
    assert update.max_retries == 3


@pytest.mark.asyncio
async def test_run_once_fails_request_past_retry_budget(mocker):
    '''The last retry fails the request instead of re-enqueueing it forever.'''
    request = _media_request()
    request.youtube_music_retry_information.retry_count = 2
    client = FakeSearchClient(queued=[request],
                              resolve_error=YoutubeMusicRetryException('rate limited'),
                              backoff_after_error=60)
    broker = FakeBroker()
    driver = _driver(client, broker, mocker, max_retries=3)

    assert await driver.run_once(asyncio.Event()) is False

    assert not client.submitted
    _, update = broker.status_updates[0]
    assert update.event == LifecycleEvent.FAILED
    assert 'rate limit exceeded' in update.failure_reason


@pytest.mark.asyncio
async def test_run_once_retry_without_backoff_window(mocker):
    '''A 429 that left no readable window still retries (backoff_seconds unset).'''
    request = _media_request()
    client = FakeSearchClient(queued=[request],
                              resolve_error=YoutubeMusicRetryException('rate limited'),
                              backoff_after_error=None)
    broker = FakeBroker()
    driver = _driver(client, broker, mocker, max_retries=3)

    assert await driver.run_once(asyncio.Event()) is False

    assert len(client.submitted) == 1
    _, update = broker.status_updates[0]
    assert update.event == LifecycleEvent.RETRY_SEARCH


@pytest.mark.asyncio
async def test_run_once_retry_defaults_priority_to_none(mocker):
    '''An unprioritised guild re-enqueues with priority=None (the default bucket).'''
    request = _media_request(guild_id=7)
    client = FakeSearchClient(queued=[request],
                              resolve_error=YoutubeMusicRetryException('rate limited'))
    broker = FakeBroker()
    driver = _driver(client, broker, mocker, max_retries=3, queue_priority={42: 5})

    await driver.run_once(asyncio.Event())

    assert client.submitted == [(7, request, None)]


class HangingSearchClient(FakeSearchClient):
    '''A search client whose resolve never returns, and that can refuse resubmits.'''
    def __init__(self, *, blocked=False, **kwargs):
        super().__init__(**kwargs)
        self.started = asyncio.Event()
        self.blocked = blocked

    async def resolve(self, media_request):
        self.resolved.append(media_request)
        self.started.set()
        await asyncio.Event().wait()

    async def submit(self, guild_id, media_request, priority=None):
        if self.blocked:
            raise PutsBlocked('blocked')
        await super().submit(guild_id, media_request, priority=priority)


async def _cancel_mid_resolve(client, broker, mocker, **kwargs):
    driver = _driver(client, broker, mocker, **kwargs)
    task = asyncio.create_task(driver.run_once(asyncio.Event()))
    await client.started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_run_once_puts_a_search_cancelled_at_shutdown_back_on_the_queue(mocker):
    '''The pop deleted the request, so a driver cancelled past the drain budget resubmits it.'''
    request = _media_request(guild_id=42)
    client = HangingSearchClient(queued=[request])
    broker = FakeBroker()

    await _cancel_mid_resolve(client, broker, mocker, queue_priority={42: 5})

    assert client.submitted == [(42, request, 5)]
    assert not broker.track_queue.resolved


@pytest.mark.asyncio
async def test_run_once_drops_a_cancelled_search_whose_guild_was_torn_down(mocker):
    request = _media_request()
    client = HangingSearchClient(queued=[request], blocked=True)

    await _cancel_mid_resolve(client, FakeBroker(), mocker)

    assert not client.submitted


@pytest.mark.asyncio
async def test_run_once_holds_the_request_for_the_whole_search_and_reaps_before_the_pop(mocker):
    '''The claim covers resolve and the hand-on, and the reaper looks before anything is popped.'''
    request = _media_request()
    client = FakeSearchClient(queued=[request])
    broker = FakeBroker()
    await _driver(client, broker, mocker).run_once(asyncio.Event())
    assert client.events == ['reap', ('hold', request), 'resolve', 'release']
    assert broker.track_queue.resolved == [request]


@pytest.mark.asyncio
async def test_run_once_releases_the_hold_when_the_search_is_retried(mocker):
    '''A 429 puts the request back itself, so the claim ends with it.'''
    request = _media_request()
    client = FakeSearchClient(queued=[request], resolve_error=YoutubeMusicRetryException('429'),
                              backoff_after_error=30)
    assert await _driver(client, FakeBroker(), mocker).run_once(asyncio.Event()) is False
    assert client.events[-1] == 'release'
    assert client.submitted


@pytest.mark.asyncio
async def test_run_once_fails_a_request_the_reaper_gave_up_on(mocker):
    '''A search dropped after its workers kept dying is failed on the broker, not left looking busy.'''
    request = _media_request()
    client = FakeSearchClient()
    client.dropped = [request]
    broker = FakeBroker()
    await _driver(client, broker, mocker).run_once(asyncio.Event())
    request_uuid, update = broker.status_updates[0]
    assert request_uuid == str(request.uuid)
    assert update.event == LifecycleEvent.FAILED
    assert 'stopped repeatedly' in update.failure_reason
