'''
Expiring claims for the db pod's background loops, over the local engine.

The pod has no Redis, so the ``SET NX EX`` lock the delete-messages loop uses is not available. A
row with an expiry does the same job on Postgres and SQLite, in short statements that hold no
connection for the length of a scan (the pod runs under NullPool), which an advisory lock would.

The lease is for efficiency, not correctness: it stops every replica fetching the same history each
interval. A claim that is lost to a crash simply expires.
'''
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from opentelemetry.trace import SpanKind
from sqlalchemy import and_, insert, or_, select, update
from sqlalchemy.exc import IntegrityError

from discord_core.utils.otel import async_otel_span_wrapper

from discord_db.clients.session_store import SessionStoreBase
from discord_db.database import LoopLease
from discord_db.utils.sql_retry import async_retry_database_commands

OTEL_SPAN_PREFIX = 'db.loop_lease'


class LoopLeaseClient(SessionStoreBase):
    '''
    Take, and give back, the claim on one named loop.

    session_generator : Callable returning an async context manager yielding an AsyncSession
    holder : Who is asking. Defaults to a fresh id per process, so a restarted pod does not
             inherit its predecessor's claim: it waits for it to expire.
    '''

    def __init__(self, session_generator, holder: str | None = None, write_gate=None):
        super().__init__(session_generator, write_gate)
        self.holder = holder or uuid4().hex

    async def acquire(self, name: str, ttl_seconds: float) -> bool:
        '''
        Claim ``name`` for ``ttl_seconds``; False when another holder has an unexpired claim.

        Renews a claim this holder already has. A row that exists but was not claimed is someone
        else's, so that answers False without an insert: inserting would fail on the primary key every
        tick a claim is held, which is the common case, and record an ERROR span each time. Only two
        replicas racing on a missing row both insert, and the primary key lets one win.

        name : Loop name
        ttl_seconds : How long the claim stands if it is not released
        '''
        async with async_otel_span_wrapper(f'{OTEL_SPAN_PREFIX}.acquire', kind=SpanKind.INTERNAL):
            now = datetime.now(timezone.utc)
            expires_at = now + timedelta(seconds=ttl_seconds)
            async with self.session_generator() as db_session:
                result = await async_retry_database_commands(
                    db_session, lambda: self._claim_existing(db_session, name, now, expires_at))
                if result.rowcount:
                    return True
                if await self._row_exists(db_session, name):
                    return False
                try:
                    await async_retry_database_commands(
                        db_session, lambda: self._claim_new(db_session, name, expires_at))
                except IntegrityError:
                    await db_session.rollback()
                    return False
                return True

    async def _claim_existing(self, db_session, name: str, now: datetime, expires_at: datetime):
        '''Take a row that is expired or already ours; commits.'''
        result = await db_session.execute(
            update(LoopLease)
            .where(and_(LoopLease.name == name,
                        or_(LoopLease.expires_at < now, LoopLease.holder == self.holder)))
            .values(holder=self.holder, expires_at=expires_at))
        await db_session.commit()
        return result

    @staticmethod
    async def _row_exists(db_session, name: str) -> bool:
        '''Whether ``name`` has a row at all, claimed or expired.'''
        found = await db_session.execute(select(LoopLease.name).where(LoopLease.name == name))
        return found.first() is not None

    async def _claim_new(self, db_session, name: str, expires_at: datetime) -> None:
        '''Insert the first claim on ``name``; commits.'''
        await db_session.execute(
            insert(LoopLease).values(name=name, holder=self.holder, expires_at=expires_at))
        await db_session.commit()
