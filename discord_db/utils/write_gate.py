'''
One writer at a time in the db pod.

The database is a SQLite file and the pod is one process, so every writer in it goes through the one
file lock anyway: SQLite lets a single writer in and makes the others wait (``busy_timeout``). What that
does not do is make a *sequence* a unit. A store method that reads, decides, then writes is several
statements, and a second request can run its own read between the first's read and write. Run twenty
at once and the probe that found this stored 19 items in a playlist capped at 5, 15 history playlists
for one guild, and 15 ``guild`` rows for one guild id.

The gate is that unit: a write method takes it before it starts and keeps it to the end, checks and
retries included, so the next write sees what this one left. Reads do not take it (WAL lets them run
alongside a writer).

It is a lock in this process, which is enough because the pod is one replica. A rolling update briefly
runs two pods on the same file; the unique indexes on the rows that must be one per guild cover that
window. The wait is not in any span: a request that waited its turn looks the same as one that did not.
'''
import asyncio
from contextlib import asynccontextmanager
from functools import wraps


class WriteGate:
    '''A fair lock shared by every store in the pod, so their writes take turns.'''

    def __init__(self):
        self._lock = asyncio.Lock()

    @asynccontextmanager
    async def hold(self):
        '''Wait for the turn, keep it for the block, give it up however the block ends.'''
        async with self._lock:
            yield


def serialized(method):
    '''
    Run a store's write method holding its gate.

    The method must not call another ``serialized`` method of a store sharing the gate: the lock is not
    re-entrant, so the inner call would wait on the outer for ever.
    '''
    @wraps(method)
    async def wrapper(self, *args, **kwargs):
        async with self.write_gate.hold():
            return await method(self, *args, **kwargs)
    return wrapper
