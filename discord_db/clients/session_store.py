'''
Shared plumbing for the in-process persistence stores.

Three clients now implement Protocols from `interfaces/database_protocols.py`
over a session generator -- video cache, markov, playlists -- and the same four
lines kept appearing in each: open a session, run a statement under the retry
wrapper, map the rows to entries, close. Pylint's duplicate-code check caught
the third copy, which is the right moment to name the shape rather than to
silence the check.

The base owns the *plumbing*, not the queries. Every method here takes a
statement the caller built and a function that turns one row into a value, so
nothing about what a store asks for or what it returns leaks in here. That
matters for the seam: when a store moves behind HTTP it stops inheriting from
this entirely, and nothing it promised its callers changes.
'''
from typing import Callable, List

from sqlalchemy import select

from discord_db.utils.sql_retry import async_retry_database_commands
from discord_db.utils.write_gate import WriteGate


class SessionStoreBase():
    '''
    A store backed by a session generator over the local engine.

    session_generator : Callable returning an async context manager yielding an
                        AsyncSession
    write_gate : The gate the pod's writes take turns at (utils/write_gate.py). Every store of a pod is
                 given the same one; a store left to default gets its own, which is right for a test.
    '''

    def __init__(self, session_generator: Callable, write_gate: WriteGate | None = None):
        self.session_generator: Callable = session_generator
        self.write_gate: WriteGate = write_gate or WriteGate()

    async def _select_all(self, statement, build: Callable) -> List:
        '''
        Run a select and build a value from every row.

        Rows are converted inside the session block, which is the whole point:
        the caller reads the results after this returns, and a live instance
        would be detached by then.

        statement : Sqlalchemy select to run
        build : Callable turning one row into the value to return
        '''
        async with self.session_generator() as db_session:
            rows = await async_retry_database_commands(
                db_session, lambda: db_session.execute(statement))
            return [build(row) for row in rows.scalars().all()]

    async def _delete_row(self, model, row_id: int, scope: Callable | None = None) -> bool:
        '''
        Delete one row by primary key. False when it was already gone.

        model : Sqlalchemy model class
        row_id : Primary key value
        scope : Narrows the select of the row (a join and a where, say): a row outside it is treated as not there
        '''
        async with self.session_generator() as db_session:
            async def delete_record():
                if scope is None:
                    row = await db_session.get(model, row_id)
                else:
                    row = (await db_session.execute(
                        scope(select(model).where(model.id == row_id)))).scalars().first()
                if not row:
                    return False
                await db_session.delete(row)
                await db_session.commit()
                return True

            return await async_retry_database_commands(db_session, delete_record)
