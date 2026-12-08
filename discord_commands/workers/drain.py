'''
The shutdown rule every background job in this pod follows: finish what you hold, within a budget.

On SIGTERM a job is told to stop taking work, then given ``timeout`` seconds to finish the item it
is on. Only what is still running after that is cancelled, and that is logged at WARNING, because it
is the case where work is interrupted: a job holding something popped from the broker puts it back
on CancelledError (loop_logic/music_results.py), one holding only in-memory work drops it. This is the pod's copy of the drain the queue-consumer pods
get from ``discord_core``'s ``worker_pod_main_loop``; this pod pins a core release that predates it.
'''
from asyncio import Task, gather, wait
from logging import Logger
from typing import Iterable

# The budget a job gets when it names none. The whole shutdown runs inside the pod's termination
# grace period, so the jobs drain side by side (cli/commands.py) rather than one after another.
DEFAULT_DRAIN_SECONDS = 10.0


async def drain_tasks(tasks: Iterable[Task], timeout: float, logger: Logger, label: str) -> int:
    '''
    Wait up to ``timeout`` seconds for ``tasks`` to finish, then cancel the rest.

    Returns how many were cancelled. The tasks must already have been told to stop (a stop event,
    or nothing more to take): this only waits.
    '''
    pending = [task for task in tasks if not task.done()]
    if not pending:
        return 0
    _, unfinished = await wait(pending, timeout=timeout)
    if not unfinished:
        return 0
    logger.warning(f'{label} :: drain budget of {timeout:.0f}s spent, cancelling {len(unfinished)} task(s) mid-work')
    for task in unfinished:
        task.cancel()
    await gather(*unfinished, return_exceptions=True)
    return len(unfinished)
