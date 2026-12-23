import pytest

from discord_commands.workers import command_claims
from testing.command_queue import fake_manager, make_claims


@pytest.mark.asyncio
async def test_accept_queues_once_per_request_id():
    claims = make_claims()
    assert await claims.accept(1, 'r-1', 'payload', 600) is True
    assert await claims.accept(1, 'r-1', 'payload', 600) is False
    assert await claims.guilds() == [1]


@pytest.mark.asyncio
async def test_claim_takes_the_oldest_and_ack_forgets_it():
    manager = fake_manager()
    claims = make_claims(manager)
    await claims.accept(1, 'r-1', 'first', 600)
    await claims.accept(1, 'r-2', 'second', 600)
    assert await claims.claim(1) == 'first'
    assert await manager.client.llen(f'{command_claims.PROCESSING_PREFIX}w1:1') == 1
    await claims.ack(1, 'first')
    assert await manager.client.llen(f'{command_claims.PROCESSING_PREFIX}w1:1') == 0
    assert await claims.claim(1) == 'second'
    assert await claims.claim(2) is None


@pytest.mark.asyncio
async def test_heads_are_each_guilds_oldest_waiting_command():
    claims = make_claims()
    await claims.accept(1, 'r-1', 'first', 600)
    await claims.accept(1, 'r-2', 'second', 600)
    await claims.accept(2, 'r-3', 'other', 600)
    assert await claims.heads() == {1: 'first', 2: 'other'}
    await claims.claim(1)
    assert (await claims.heads())[1] == 'second'


@pytest.mark.asyncio
async def test_release_puts_the_command_back_as_the_next_to_claim():
    claims = make_claims()
    await claims.accept(1, 'r-1', 'first', 600)
    await claims.accept(1, 'r-2', 'second', 600)
    await claims.claim(1)
    await claims.release(1)
    assert await claims.claim(1) == 'first'


@pytest.mark.asyncio
async def test_finish_guild_forgets_a_guild_only_when_nothing_is_queued():
    claims = make_claims()
    await claims.accept(1, 'r-1', 'first', 600)
    assert await claims.finish_guild(1) is False
    assert await claims.guilds() == [1]
    await claims.claim(1)
    assert await claims.finish_guild(1) is True
    assert await claims.guilds() == []


@pytest.mark.asyncio
async def test_reap_puts_back_only_what_a_dead_worker_held():
    manager = fake_manager()
    dead, live, me = make_claims(manager, 'dead'), make_claims(manager, 'live'), make_claims(manager, 'me')
    for guild_id, request_id in ((1, 'a'), (2, 'b'), (3, 'c')):
        await dead.accept(guild_id, request_id, request_id, 600)
    await dead.claim(1)
    await dead.claim(2)
    await live.accept(4, 'd', 'd', 600)
    await live.claim(4)
    await live.refresh_lease()
    await me.accept(5, 'e', 'e', 600)
    await me.claim(5)
    assert await me.reap() == {1: 1, 2: 1}
    assert await me.claim(1) == 'a'
    assert await manager.client.llen(f'{command_claims.PROCESSING_PREFIX}live:4') == 1
    assert await manager.client.llen(f'{command_claims.PROCESSING_PREFIX}me:5') == 1
    assert await me.reap() == {}


@pytest.mark.asyncio
async def test_record_claim_counts_and_expires():
    manager = fake_manager()
    claims = make_claims(manager)
    assert [await claims.record_claim('r-1'), await claims.record_claim('r-1')] == [1, 2]
    assert 0 < await manager.client.ttl(f'{command_claims.ATTEMPTS_PREFIX}r-1') <= command_claims.BOOKKEEPING_TTL_SECONDS


@pytest.mark.asyncio
async def test_mark_started_is_true_only_the_first_time():
    claims = make_claims()
    assert await claims.mark_started('r-1') is True
    assert await claims.mark_started('r-1') is False


@pytest.mark.asyncio
async def test_teardowns_are_recorded_until_finished():
    claims = make_claims()
    await claims.add_teardown(7)
    await claims.add_teardown(3)
    await claims.add_teardown(7)
    assert await claims.pending_teardowns() == [3, 7]
    await claims.finish_teardown(3)
    assert await claims.pending_teardowns() == [7]


@pytest.mark.asyncio
async def test_reap_walks_the_keyspace_with_a_wide_scan(mocker):
    manager = fake_manager()
    scan = mocker.spy(manager.client, 'scan_iter')
    await make_claims(manager).reap()
    assert scan.call_args.kwargs['count'] == command_claims.SCAN_COUNT
