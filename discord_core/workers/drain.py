'''
The shutdown rule every background job follows: finish what you hold, within a budget.

On SIGTERM a job is told to stop taking work (a stop event, or nothing more to take), then given
``timeout`` seconds to finish the item it is on. Only what is still running after that is
cancelled, and that is logged at WARNING, because it is the case where work is interrupted: a job
holding only in-memory work drops it, and a job that popped an item from Redis has to put it back
itself on ``CancelledError``.

One copy, here, because the pods each grew their own and the copies drift on exactly the parts worth
getting right: the cancelled tasks are *awaited* before the caller closes anything, so a driver that
puts its item back still has Redis and its clients open to do it.
'''
from asyncio import Task, gather, wait
from logging import Logger
from typing import Iterable


async def drain_tasks(tasks: Iterable[Task], timeout: float, logger: Logger, label: str) -> int:
    '''
    Wait up to ``timeout`` seconds for ``tasks`` to finish, then cancel the rest.

    ``label`` names the caller in the log lines (a pod, or a job inside one). The tasks must already
    have been told to stop: this only waits. Cancelling after the budget is still right (Kubernetes
    SIGKILLs at the grace period regardless), and the cancelled tasks are awaited here, so by the
    time this returns none is still running.

    Returns how many tasks were cancelled.
    '''
    pending = [task for task in tasks if not task.done()]
    if not pending:
        return 0
    logger.info('%s :: waiting up to %.0fs for %d task(s) to finish', label, timeout, len(pending))
    _, unfinished = await wait(pending, timeout=timeout)
    if not unfinished:
        return 0
    logger.warning('%s :: drain budget of %.0fs spent, cancelling %d task(s) mid-work',
                   label, timeout, len(unfinished))
    for task in unfinished:
        task.cancel()
    await gather(*unfinished, return_exceptions=True)
    return len(unfinished)
