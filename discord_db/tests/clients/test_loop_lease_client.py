from datetime import datetime, timedelta, timezone
from functools import partial

import pytest
from sqlalchemy import select, update

from discord_db.clients.loop_lease_client import LoopLeaseClient
from discord_db.database import LoopLease

from testing.db_helpers import fake_engine  #pylint:disable=unused-import
from testing.db_helpers import async_mock_session


def build_client(fake_engine, holder):  #pylint:disable=redefined-outer-name
    return LoopLeaseClient(partial(async_mock_session, fake_engine), holder=holder)


async def expire(fake_engine, name):  #pylint:disable=redefined-outer-name
    async with async_mock_session(fake_engine) as session:
        await session.execute(update(LoopLease).where(LoopLease.name == name).values(
            expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)))
        await session.commit()


@pytest.mark.asyncio
async def test_first_claim_is_taken_and_a_second_holder_is_refused(fake_engine):  #pylint:disable=redefined-outer-name
    first = build_client(fake_engine, 'a')
    second = build_client(fake_engine, 'b')
    assert await first.acquire('markov_scan', 60) is True
    assert await second.acquire('markov_scan', 60) is False
    async with async_mock_session(fake_engine) as session:
        rows = (await session.execute(select(LoopLease))).scalars().all()
    assert [(row.name, row.holder) for row in rows] == [('markov_scan', 'a')]


@pytest.mark.asyncio
async def test_the_holder_renews_its_own_claim(fake_engine):  #pylint:disable=redefined-outer-name
    first = build_client(fake_engine, 'a')
    assert await first.acquire('markov_scan', 60) is True
    assert await first.acquire('markov_scan', 60) is True


@pytest.mark.asyncio
async def test_an_expired_claim_passes_to_the_next_holder(fake_engine):  #pylint:disable=redefined-outer-name
    first = build_client(fake_engine, 'a')
    second = build_client(fake_engine, 'b')
    await first.acquire('markov_scan', 60)
    await expire(fake_engine, 'markov_scan')
    assert await second.acquire('markov_scan', 60) is True
    assert await first.acquire('markov_scan', 60) is False


@pytest.mark.asyncio
async def test_claims_on_different_names_do_not_collide(fake_engine):  #pylint:disable=redefined-outer-name
    assert await build_client(fake_engine, 'a').acquire('one', 60) is True
    assert await build_client(fake_engine, 'b').acquire('two', 60) is True


def test_the_default_holder_is_unique_per_client():
    assert LoopLeaseClient(None).holder != LoopLeaseClient(None).holder
