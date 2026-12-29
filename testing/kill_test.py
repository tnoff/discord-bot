'''
Hard-kill test for the queues that must survive a SIGKILL: ``ClaimedPops`` and the dispatcher's in-flight record.

Run it by hand after changing either one (it needs Docker, and takes about a minute):

    python -m testing.kill_test

It starts a throwaway Redis 7 in a container (a real one: the dispatcher's scripts need Lua), loads dummy work,
runs real worker processes against it and kills them with SIGKILL while they hold items. A second worker then has
to finish everything the first left behind. Nothing here touches a real Redis, Discord or any other service.

Scenarios:

- ``claims``: workers pop dummy requests under a claim, are killed while all of them hold one, and a new worker
  must finish every request (a repeat is allowed, a loss is not).
- ``poison``: one request kills whichever worker takes it. It must be dropped after three takes, and the rest
  of the requests must still finish.
- ``dispatch``: workers take lanes of a ``RedisDispatchQueue``, are killed mid-item, and a new worker's
  ``recover()`` must put the items back so every one runs.

Leases are shortened to a few seconds, so a run takes about a minute rather than a few.
'''
import argparse
import asyncio
import json
import logging
import os
import signal
import subprocess
import sys
import tempfile
import time
from asyncio.subprocess import Process
from pathlib import Path

from redis.asyncio import Redis

from discord_core.clients.redis_client import RedisManager
from discord_core.utils import dispatch_queue
from discord_core.utils.claimed_pops import ClaimedPops
from discord_core.utils.dispatch_queue import RedisDispatchQueue

LEASE_SECONDS = 3.0
REAP_SECONDS = 1.0
RECOVER_SECONDS = 6.0
WORK_SECONDS = 1.0
WORKERS_PER_PROCESS = 4
CLAIM_ITEMS = 24
POISON_ITEMS = 8
DISPATCH_GUILDS = 6
DISPATCH_ITEMS_PER_GUILD = 4
SCENARIO_TIMEOUT_SECONDS = 90

CLAIMS_QUEUE = 'kt:queue'
CLAIMS_DONE = 'kt:done'
DISPATCH_DONE = 'kt:dispatch:done'
DISPATCH_RUNS = 'kt:dispatch:runs'


# ----------------------------------------------------------------------
# Worker processes
# ----------------------------------------------------------------------

async def _claims_worker(url: str, lanes: int) -> None:
    '''Pop requests off the dummy queue, work them under a claim, and reap other workers' lapsed claims.'''
    manager = RedisManager(url)
    await manager.start()
    client = manager.client
    claims = ClaimedPops(manager, 'kt', lease_seconds=LEASE_SECONDS, reap_interval_seconds=REAP_SECONDS)

    async def requeue(raw: str) -> None:
        await client.lpush(CLAIMS_QUEUE, raw)

    async def lane() -> None:
        while True:
            await claims.reap(requeue)
            raw = await client.rpop(CLAIMS_QUEUE)
            if raw is None:
                await asyncio.sleep(0.1)
                continue
            item = json.loads(raw)
            await claims.claim(item['id'], raw)
            async with claims.holding(item['id']):
                if item.get('poison'):
                    os._exit(1)  # a request that takes its worker down with it, past any cleanup
                await asyncio.sleep(WORK_SECONDS)
                await client.sadd(CLAIMS_DONE, item['id'])

    await asyncio.gather(*(lane() for _ in range(lanes)))


async def _dispatch_worker(url: str, lanes: int) -> None:
    '''Take dispatcher lanes and work their items, and run ``recover()`` as the dispatcher does, only faster.'''
    # The module reads these at call time. Shortened so a lapsed hold does not take a minute.
    setattr(dispatch_queue, '_SERVING_TTL', int(LEASE_SECONDS))
    setattr(dispatch_queue, '_SERVING_REFRESH', 1)
    client = Redis.from_url(url, decode_responses=True)
    queue = RedisDispatchQueue(client, 0, f'pod-{os.getpid()}')

    async def lane() -> None:
        while True:
            taken = await queue.dequeue(timeout=1)
            if taken is None:
                continue
            member, payload = taken
            async with queue.serving(payload):
                await client.rpush(DISPATCH_RUNS, member)
                await asyncio.sleep(WORK_SECONDS)
                await client.sadd(DISPATCH_DONE, member)

    async def recoverer() -> None:
        while True:
            await queue.recover()
            await asyncio.sleep(RECOVER_SECONDS)

    await asyncio.gather(recoverer(), *(lane() for _ in range(lanes)))


# ----------------------------------------------------------------------
# Orchestration
# ----------------------------------------------------------------------

class Harness:
    '''A throwaway Redis in a container, the worker processes started against it, and the logs they wrote.'''

    def __init__(self, logdir: Path):
        self._logdir = logdir
        self._name = f'kt-redis-{os.getpid()}'
        self._procs: list[Process] = []
        self._logs = 0
        self.url = ''
        self.redis: Redis | None = None

    async def start_redis(self) -> None:
        '''Start the container, and wait until it answers.'''
        subprocess.run(['docker', 'run', '-d', '--rm', '--name', self._name, '-p', '127.0.0.1::6379',
                        'redis:7-alpine'], check=True, capture_output=True)
        mapping = subprocess.run(['docker', 'port', self._name, '6379/tcp'], check=True, capture_output=True,
                                 text=True).stdout.split()[0]
        self.url = f'redis://127.0.0.1:{mapping.rsplit(":", 1)[1]}/0'
        self.redis = Redis.from_url(self.url, decode_responses=True)
        deadline = time.time() + 20
        while True:
            try:
                await self.redis.ping()
                return
            except OSError:
                if time.time() > deadline:
                    raise
                await asyncio.sleep(0.2)

    async def stop(self) -> None:
        '''Kill the workers this run started and remove the container.'''
        for proc in self._procs:
            if proc.returncode is None:
                proc.kill()
        if self.redis is not None:
            await self.redis.aclose()
        subprocess.run(['docker', 'stop', '-t', '1', self._name], capture_output=True, check=False)

    async def reset(self) -> None:
        '''Stop the workers, forget their logs and empty the throwaway Redis, between scenarios.'''
        for proc in self._procs:
            if proc.returncode is None:
                await self.sigkill(proc)
        self._procs.clear()
        for path in self._logdir.glob('*.log'):
            path.unlink()
        await self.redis.flushall()

    async def spawn(self, role: str, lanes: int = WORKERS_PER_PROCESS) -> Process:
        '''Start a worker process. Its log goes to a file of its own so a scenario can read what it reported.'''
        self._logs += 1
        with (self._logdir / f'{role}-{self._logs}.log').open('w', encoding='utf-8') as log:
            proc = await asyncio.create_subprocess_exec(
                sys.executable, '-m', 'testing.kill_test', '--worker', role, '--url', self.url,
                '--lanes', str(lanes), stdout=log, stderr=subprocess.STDOUT)
        self._procs.append(proc)
        return proc

    async def keep_one_alive(self, role: str, lanes: int = WORKERS_PER_PROCESS) -> None:
        '''Start a worker if every one this run started has died.'''
        if all(proc.returncode is not None for proc in self._procs):
            await self.spawn(role, lanes)

    def logs(self) -> str:
        '''Everything the workers logged so far.'''
        return ''.join(path.read_text(encoding='utf-8') for path in sorted(self._logdir.glob('*.log')))

    async def wait_for(self, condition, what: str, timeout: float = SCENARIO_TIMEOUT_SECONDS) -> None:
        '''Poll an async condition every 20 ms.'''
        deadline = time.time() + timeout
        while not await condition():
            if time.time() > deadline:
                raise TimeoutError(f'timed out waiting for {what}')
            await asyncio.sleep(0.02)

    @staticmethod
    async def sigkill(proc: Process) -> None:
        '''SIGKILL: no handler, no finally block, no chance to ack anything.'''
        os.kill(proc.pid, signal.SIGKILL)
        await proc.wait()


async def _drain(harness: Harness, queue_done, total: int, what: str) -> None:
    '''Wait for ``queue_done`` to report ``total``.'''
    async def finished() -> bool:
        return await queue_done() >= total
    await harness.wait_for(finished, what)


async def scenario_claims(harness: Harness) -> list[str]:
    '''Kill a worker that holds a claim on every one of its lanes; a second worker must finish all the requests.'''
    ids = [f'request.{i}' for i in range(CLAIM_ITEMS)]
    await harness.redis.lpush(CLAIMS_QUEUE, *(json.dumps({'id': i}) for i in ids))
    first = await harness.spawn('claims')
    await harness.wait_for(lambda: _count(harness.redis.zcard('kt:claims'), WORKERS_PER_PROCESS), 'claims held')
    held = await harness.redis.zrange('kt:claims', 0, -1)
    await harness.sigkill(first)
    print(f'  killed worker holding {sorted(held)}')
    await harness.spawn('claims')
    await _drain(harness, lambda: harness.redis.scard(CLAIMS_DONE), len(ids), 'every request done')
    done = await harness.redis.smembers(CLAIMS_DONE)
    failures = [f'lost {i}' for i in ids if i not in done]
    if 'Putting back' not in harness.logs():
        failures.append('no "Putting back" log: the kill did not strand anything')
    leftover = await harness.redis.zcard('kt:claims'), await harness.redis.hlen('kt:deliveries')
    if leftover != (0, 0):
        failures.append(f'claims/deliveries left behind: {leftover}')
    return failures


async def scenario_poison(harness: Harness) -> list[str]:
    '''A request that kills every worker taking it is dropped after three takes; the others still finish.'''
    ids = [f'request.{i}' for i in range(POISON_ITEMS)]
    items = [json.dumps({'id': i}) for i in ids] + [json.dumps({'id': 'request.poison', 'poison': True})]
    await harness.redis.lpush(CLAIMS_QUEUE, *items)
    await harness.spawn('claims', lanes=1)  # one lane: the poison request is the only item its death can strand

    async def settled() -> bool:
        await harness.keep_one_alive('claims', lanes=1)
        return 'Dropped request.poison' in harness.logs()
    await harness.wait_for(settled, 'the poison request to be dropped')
    await _drain(harness, lambda: harness.redis.scard(CLAIMS_DONE), len(ids), 'the other requests done')
    done = await harness.redis.smembers(CLAIMS_DONE)
    failures = [f'lost {i}' for i in ids if i not in done]
    if 'request.poison' in done:
        failures.append('the poison request finished')
    if 'taken 3 times' not in harness.logs():
        failures.append('the poison request was dropped before its third take')
    return failures


async def scenario_dispatch(harness: Harness) -> list[str]:
    '''Kill a dispatcher worker that holds a lane per worker; a second one must run every item.'''
    queue = RedisDispatchQueue(harness.redis, 0, 'seeder')
    members = []
    for guild in range(1, DISPATCH_GUILDS + 1):
        for number in range(DISPATCH_ITEMS_PER_GUILD):
            member = f'item-{guild}-{number}'
            members.append(member)
            await queue.enqueue(member, {'guild_id': guild, 'n': number}, priority=0)
    first = await harness.spawn('dispatch')

    async def lanes_held() -> bool:
        return len([key async for key in harness.redis.scan_iter('discord_bot:dispatch:inflight:0:*')]) \
            >= WORKERS_PER_PROCESS
    await harness.wait_for(lanes_held, 'lanes taken')
    held = [key async for key in harness.redis.scan_iter('discord_bot:dispatch:inflight:0:*')]
    await harness.sigkill(first)
    print(f'  killed worker holding {sorted(held)}')
    await harness.spawn('dispatch')
    await _drain(harness, lambda: harness.redis.scard(DISPATCH_DONE), len(members), 'every item run')
    done = await harness.redis.smembers(DISPATCH_DONE)
    failures = [f'lost {m}' for m in members if m not in done]
    runs = await harness.redis.lrange(DISPATCH_RUNS, 0, -1)
    print(f'  {len(runs)} runs for {len(members)} items ({len(runs) - len(set(runs))} repeats)')
    return failures


async def _count(awaitable, at_least: int) -> bool:
    '''True once the awaited count reaches ``at_least``.'''
    return await awaitable >= at_least


SCENARIOS = {'claims': scenario_claims, 'poison': scenario_poison, 'dispatch': scenario_dispatch}


async def orchestrate(names: list[str]) -> int:
    '''Run the named scenarios, one after another, against one container. Return the process exit code.'''
    failed = 0
    with tempfile.TemporaryDirectory(prefix='kill-test-') as logdir:
        harness = Harness(Path(logdir))
        try:
            await harness.start_redis()
            for name in names:
                await harness.reset()
                print(f'{name}:')
                try:
                    failures = await SCENARIOS[name](harness)
                except TimeoutError as error:
                    failures = [str(error), 'worker logs:', harness.logs()[-2000:]]
                print(f'  {"PASS" if not failures else "FAIL"}')
                for failure in failures:
                    print(f'  - {failure}')
                failed += bool(failures)
        finally:
            await harness.stop()
    return 1 if failed else 0


def main() -> int:
    '''Entry point: no arguments runs every scenario; ``--worker`` is how the harness starts its workers.'''
    parser = argparse.ArgumentParser(description=__doc__.split('\n', maxsplit=2)[1])
    parser.add_argument('--worker', choices=['claims', 'dispatch'], help=argparse.SUPPRESS)
    parser.add_argument('--url', help=argparse.SUPPRESS)
    parser.add_argument('--lanes', type=int, default=WORKERS_PER_PROCESS, help=argparse.SUPPRESS)
    parser.add_argument('--only', nargs='+', choices=sorted(SCENARIOS), default=sorted(SCENARIOS))
    args = parser.parse_args()
    if args.worker:
        logging.basicConfig(level=logging.WARNING, format='%(name)s %(levelname)s %(message)s')
        asyncio.run({'claims': _claims_worker, 'dispatch': _dispatch_worker}[args.worker](args.url, args.lanes))
        return 0
    return asyncio.run(orchestrate(args.only))


if __name__ == '__main__':
    sys.exit(main())
