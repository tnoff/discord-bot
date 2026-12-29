'''Claims over a Redis queue: a kill mid-item costs a repeat, not the item.'''
import asyncio
from types import SimpleNamespace

import pytest

from discord_core.utils.claimed_pops import ClaimedPops

CLAIMS = 'q:claims'
DELIVERIES = 'q:deliveries'


@pytest.fixture(name='claims')
def claims_fixture(redis_client):
    '''A claim store with a short lease so a lapse is a fraction of a second away.'''
    return ClaimedPops(SimpleNamespace(client=redis_client), 'q', lease_seconds=0.2, max_deliveries=3,
                       reap_interval_seconds=0.0)


async def _lapse(redis_client, request_id):
    await redis_client.zadd(CLAIMS, {request_id: 1.0})


@pytest.mark.asyncio
async def test_a_claim_keeps_the_payload_and_counts_the_take(claims, redis_client):
    '''The payload is stored under the claim, with an expiry and a delivery count of one.'''
    await claims.claim('r1', '{"a": 1}')
    assert await redis_client.get('q:claim:r1') == '{"a": 1}'
    assert await redis_client.zscore(CLAIMS, 'r1') > 0
    assert await redis_client.hget(DELIVERIES, 'r1') == '1'


@pytest.mark.asyncio
async def test_ack_forgets_the_claim(claims, redis_client):
    '''Nothing of the request is left once it is acked.'''
    await claims.claim('r1', 'raw')
    await claims.ack('r1')
    assert await redis_client.exists('q:claim:r1', CLAIMS, DELIVERIES) == 0


@pytest.mark.asyncio
async def test_holding_acks_on_a_clean_exit(claims, redis_client):
    '''A body that returns finished the item.'''
    await claims.claim('r1', 'raw')
    async with claims.holding('r1'):
        assert await redis_client.zscore(CLAIMS, 'r1') is not None
    assert await redis_client.exists('q:claim:r1') == 0


@pytest.mark.asyncio
async def test_holding_acks_on_a_cancel(claims, redis_client):
    '''A cancel is the shutdown path, which has put the request back itself.'''
    await claims.claim('r1', 'raw')

    async def body():
        async with claims.holding('r1'):
            await asyncio.sleep(10)

    task = asyncio.create_task(body())
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await redis_client.exists('q:claim:r1') == 0


@pytest.mark.asyncio
async def test_holding_keeps_the_claim_when_the_body_raises(claims, redis_client):
    '''An unexpected error leaves the claim for the reaper to try again.'''
    await claims.claim('r1', 'raw')
    with pytest.raises(RuntimeError):
        async with claims.holding('r1'):
            raise RuntimeError('boom')
    assert await redis_client.get('q:claim:r1') == 'raw'


@pytest.mark.asyncio
async def test_holding_refreshes_the_expiry_while_the_body_runs(claims, redis_client):
    '''A long item stays ahead of the reaper: the expiry moves out past the first lease.'''
    await claims.claim('r1', 'raw')
    first = await redis_client.zscore(CLAIMS, 'r1')
    async with claims.holding('r1'):
        await asyncio.sleep(0.3)
        assert await redis_client.zscore(CLAIMS, 'r1') > first + 0.1
        assert await claims.reap(_collect([]), force=True) == 0


@pytest.mark.asyncio
async def test_a_refresh_does_not_bring_back_an_acked_claim(claims, redis_client):
    '''ZADD XX: a beat that lands after the ack leaves nothing behind.'''
    await claims.claim('r1', 'raw')
    await claims.ack('r1')
    await claims.refresh('r1')
    assert await redis_client.zcard(CLAIMS) == 0


@pytest.mark.asyncio
async def test_a_refresh_error_skips_a_beat_not_the_item(claims, mocker, caplog):
    '''Redis blips for one beat: the loop logs it and the next beat still refreshes.'''
    await claims.claim('r1', 'raw')
    real = claims.refresh
    calls = []

    async def flaky(request_id):
        calls.append(request_id)
        if len(calls) == 1:
            raise ConnectionError('blip')
        await real(request_id)

    mocker.patch.object(claims, 'refresh', flaky)
    async with claims.holding('r1'):
        await asyncio.sleep(0.25)
    assert len(calls) >= 2
    assert 'Could not refresh the claim on r1' in caplog.text


def _collect(into):
    async def requeue(raw):
        into.append(raw)
    return requeue


@pytest.mark.asyncio
async def test_reap_hands_back_a_lapsed_claim_once(claims, redis_client):
    '''An expired claim goes to the callback and is gone, so a second reap finds nothing.'''
    await claims.claim('r1', 'raw')
    await _lapse(redis_client, 'r1')
    handed = []
    assert await claims.reap(_collect(handed)) == 1
    assert handed == ['raw']
    assert await claims.reap(_collect(handed)) == 0
    assert await redis_client.exists('q:claim:r1') == 0


@pytest.mark.asyncio
async def test_reap_leaves_a_live_claim_alone(redis_client):
    '''A claim whose expiry is ahead is still being worked.'''
    claims_lease = ClaimedPops(SimpleNamespace(client=redis_client), 'q', lease_seconds=600)
    await claims_lease.claim('r2', 'raw2')
    handed = []
    assert await claims_lease.reap(_collect(handed), force=True) == 0
    assert not handed


@pytest.mark.asyncio
async def test_reap_skips_a_claim_refreshed_after_the_range_was_read(claims, redis_client, mocker):
    '''The expiry moved between the range and the removal: the worker is alive, so the claim stays.'''
    await claims.claim('r1', 'raw')
    await _lapse(redis_client, 'r1')
    real = redis_client.zrangebyscore

    async def range_then_refresh(*args, **kwargs):
        found = await real(*args, **kwargs)
        await claims.refresh('r1')
        return found

    mocker.patch.object(redis_client, 'zrangebyscore', range_then_refresh)
    handed = []
    assert await claims.reap(_collect(handed)) == 0
    assert await redis_client.get('q:claim:r1') == 'raw'


@pytest.mark.asyncio
async def test_reap_leaves_a_claim_another_reaper_has(claims, redis_client):
    '''Another pod's reaper holds the claim's reaping key: this pod does not queue it again too.'''
    await claims.claim('r1', 'raw')
    await _lapse(redis_client, 'r1')
    await redis_client.set('q:reaping:r1', '1', ex=30)
    handed = []
    assert await claims.reap(_collect(handed)) == 0
    assert not handed


@pytest.mark.asyncio
async def test_a_reaper_killed_after_queueing_leaves_the_claim_for_the_next_reap(claims, redis_client):
    '''The claim is forgotten only after the request is queued again, so a kill in between loses nothing.'''
    await claims.claim('r1', 'raw')
    await _lapse(redis_client, 'r1')

    async def killed(raw):
        del raw
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await claims.reap(killed)
    assert await redis_client.get('q:claim:r1') == 'raw'  # still there
    await redis_client.delete('q:reaping:r1')  # the dead reaper's key lapses
    handed = []
    assert await claims.reap(_collect(handed), force=True) == 1
    assert handed == ['raw']


@pytest.mark.asyncio
async def test_a_claim_taken_again_while_it_is_queued_is_not_forgotten(claims, redis_client):
    '''A worker took the request again before the reaper finished: its claim stays.'''
    await claims.claim('r1', 'raw')
    await _lapse(redis_client, 'r1')

    async def taken_again(raw):
        del raw
        await claims.claim('r1', 'raw')

    assert await claims.reap(taken_again) == 1
    assert await redis_client.get('q:claim:r1') == 'raw'
    assert await redis_client.zscore(CLAIMS, 'r1') > 1.0


@pytest.mark.asyncio
async def test_reap_drops_a_claim_whose_payload_is_gone(claims, redis_client):
    '''Nothing to put back: the claim and its count are cleared without a callback.'''
    await claims.claim('r1', 'raw')
    await redis_client.delete('q:claim:r1')
    await _lapse(redis_client, 'r1')
    handed = []
    assert await claims.reap(_collect(handed)) == 0
    assert not handed
    assert await redis_client.hget(DELIVERIES, 'r1') is None


@pytest.mark.asyncio
async def test_a_request_taken_too_often_is_dropped_and_logged(claims, redis_client, caplog):
    '''Three takes that never finished: the fourth reap drops it instead of queueing it again.'''
    handed = []
    dropped = []
    returned = []
    for _ in range(3):
        await claims.claim('r1', 'raw')
        await _lapse(redis_client, 'r1')
        returned.append(await claims.reap(_collect(handed), _collect(dropped), force=True))
    assert returned == [1, 1, 0]
    assert handed == ['raw', 'raw']
    assert dropped == ['raw']
    assert 'Dropped r1, taken 3 times without finishing' in caplog.text
    assert await redis_client.hget(DELIVERIES, 'r1') is None


@pytest.mark.asyncio
async def test_reap_runs_once_per_interval(redis_client):
    '''A second call inside the interval does nothing, so the loop can call it every iteration.'''
    claims = ClaimedPops(SimpleNamespace(client=redis_client), 'q', reap_interval_seconds=600)
    await claims.claim('r1', 'raw')
    await _lapse(redis_client, 'r1')
    handed = []
    assert await claims.reap(_collect(handed)) == 1
    await claims.claim('r2', 'raw2')
    await _lapse(redis_client, 'r2')
    assert await claims.reap(_collect(handed)) == 0
    assert await claims.reap(_collect(handed), force=True) == 1
