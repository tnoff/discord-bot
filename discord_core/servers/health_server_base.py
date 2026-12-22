"""
Shared raw-asyncio HTTP framing for the bot and dispatcher health servers.

Kept separate from aiohttp-based servers (servers/base.py) — these endpoints
are minimal so they can run on the dispatcher's slim image without pulling
aiohttp into the request path. They're also intentionally free of sqlalchemy
imports so the dispatcher can import the base without that dependency.
"""
import asyncio
import json
import logging
from typing import ClassVar

from discord_core.utils.loop_health import LOOP_HEALTH
from discord_core.utils.pod_lifecycle import POD_LIFECYCLE
from discord_core.utils.otel import AttributeNaming, METER_PROVIDER, MetricNaming

# ONE instrument for every pod that reports its own readiness, created once.
#
# Not one per health server, and the reason is not just that the blocks were
# identical. OTel meters keep the FIRST instrument registered under a name and
# silently drop later ones, so two modules creating `pod_ready_check` in a
# process that imported both would leave the second reporting nothing, with no
# error anywhere. That is the #951 failure, and the fix is the same: one
# instrument, one place.
_POD_READY_CHECK_COUNTER = METER_PROVIDER.create_counter(
    name=MetricNaming.POD_READY_CHECK.value,
    description='Pod health probe outcomes, by pod and by probe (liveness or readiness)',
    unit='1',
)

logger = logging.getLogger(__name__)


_READINESS_PATHS = (b'/ready', b'/readyz', b'/readiness')


async def close_writer(writer):
    """Close an asyncio writer, swallowing the OSError that wait_closed may raise."""
    writer.close()
    try:
        await writer.wait_closed()
    except OSError:
        pass


class HealthServerBase:
    """
    Minimal raw-asyncio HTTP health endpoint.

    Subclasses implement ``_check()`` to return ``(ok: bool, extra: dict)`` for
    liveness. Override ``_readiness_check()`` to add stricter peer-dependency
    probes for the readiness endpoint; defaults to the liveness result.

    Routing: ``/ready``, ``/readyz``, and ``/readiness`` invoke
    ``_readiness_check()``. Any other path invokes ``_check()``.

    Background-loop health is folded in here, once, for every process that has a
    health server (bot, dispatcher, broker, downloader): a stalled loop fails the
    probe and is named in the payload. Doing it in the base rather than in each
    subclass is the point — the heartbeat gauge and the probes then report the
    same bit, so "the alert fired" and "the pod is unhealthy" can never disagree.
    """

    # The pod this server speaks for, as it appears on pod_ready_check. Subclasses
    # that front exactly one pod set it; the shared Redis server takes it as an
    # argument because the downloader and the search pod both use that class.
    POD_NAME: ClassVar[str] = 'unknown'

    def __init__(self, port: int, bind_address: str, pod: str | None = None):
        self.pod = pod or self.POD_NAME
        self._tracked_servers: list = []
        self._serving = False
        self.port = port
        self.bind_address = bind_address

    async def _check(self) -> tuple[bool, dict]:
        """Return (overall_ok, extra_payload_fields) for liveness."""
        raise NotImplementedError

    async def _readiness_check(self) -> tuple[bool, dict]:
        """Return (overall_ok, extra_payload_fields) for readiness; defaults to _check()."""
        return await self._check()

    def track_servers(self, servers: list) -> None:
        '''
        Name the HTTP servers this pod's readiness stands for. The pod runner calls it with the pod's servers.

        The health server binds before the others, so without this a pod could answer ready for the moments
        before its own service port is bound, which is what a TCP probe on that port used to guard. It also
        keeps answering for them later: a server that stops accepting makes the pod not ready.
        '''
        self._tracked_servers = list(servers)

    def servers_not_serving(self) -> list[str]:
        '''The tracked servers that are not accepting requests, by class name.'''
        return [type(server).__name__ for server in self._tracked_servers if not server.is_serving]

    def record_readiness(self, ok: bool, probe: str = 'readiness') -> str:
        '''Record one probe outcome for this pod, and return it.'''
        outcome = 'ok' if ok else 'unavailable'
        _POD_READY_CHECK_COUNTER.add(1, {
            AttributeNaming.POD.value: self.pod,
            AttributeNaming.OUTCOME.value: outcome,
            AttributeNaming.PROBE.value: probe,
        })
        return outcome

    @staticmethod
    def _apply_loop_health(ok: bool, extra: dict) -> tuple[bool, dict]:
        """
        Fold registered background-loop health into a probe result.

        A stalled loop (no successful iteration inside its staleness window)
        fails the probe; loops that stopped deliberately during shutdown do not.
        Processes with no registered loops are unaffected, and the ``loops`` key
        is omitted entirely rather than reported as an empty dict.
        """
        loops = LOOP_HEALTH.snapshot()
        if not loops:
            return ok, extra
        stalled = LOOP_HEALTH.stalled_names()
        if stalled:
            logger.warning('Health probe failing: stalled background loops: %s', ', '.join(stalled))
        return ok and not stalled, {**extra, 'loops': loops}

    @property
    def is_serving(self) -> bool:
        """True while the endpoint is bound and accepting requests; the pod runner waits on it before RUNNING."""
        return self._serving

    async def serve(self):
        """Asyncio coroutine — schedule with asyncio.create_task()."""
        server = await asyncio.start_server(self._handle, self.bind_address, self.port)
        self._serving = True
        logger.info(f'{type(self).__name__} listening on {self.bind_address}:{self.port}')
        try:
            async with server:
                await server.serve_forever()
        finally:
            self._serving = False

    async def _handle(self, reader, writer):
        """Handle a single HTTP request and write the response."""
        try:
            # Parse the request line for path-based routing
            request_line = await reader.readline()
            parts = request_line.split(b' ', 2)
            path = parts[1] if len(parts) >= 2 else b'/'
            # Strip query string for the routing decision
            path = path.split(b'?', 1)[0]
            # Drain remaining headers so the client doesn't get a RST
            while True:
                line = await reader.readline()
                if line in (b'\r\n', b'\n', b''):
                    break

            readiness = path in _READINESS_PATHS
            if readiness:
                ok, extra = await self._readiness_check()
                # Ready only while RUNNING: not before it has finished starting, not once it stops taking work.
                ok = ok and POD_LIFECYCLE.ready
                # And only while every HTTP server the pod fronts is bound and accepting.
                silent = self.servers_not_serving()
                if silent:
                    ok = False
                    extra = {**extra, 'servers_not_serving': silent}
            else:
                ok, extra = await self._check()
            ok, extra = self._apply_loop_health(ok, extra)
            if not POD_LIFECYCLE.ready:
                extra = {**extra, 'phase': POD_LIFECYCLE.phase.name.lower()}
            # Recorded HERE, and the position is the point. The broker and db
            # servers used to count inside their own _check, which runs BEFORE
            # loop health is folded in -- so a stalled consumer loop made the
            # endpoint return 503 while the metric still said 'ok'. Emitting
            # after _apply_loop_health means pod_ready_check and the HTTP status
            # can no longer disagree, and every pod reports rather than the two
            # that happened to have an override.
            self.record_readiness(ok, 'readiness' if readiness else 'liveness')
            if ok:
                status_line = b'HTTP/1.1 200 OK\r\n'
                payload = {'status': 'ok'}
            else:
                status_line = b'HTTP/1.1 503 Service Unavailable\r\n'
                payload = {'status': 'unavailable'}
            payload.update(extra)

            body = json.dumps(payload).encode()
            headers = (
                b'Content-Type: application/json\r\n'
                + b'Content-Length: ' + str(len(body)).encode() + b'\r\n'
                + b'Connection: close\r\n'
                + b'\r\n'
            )
            writer.write(status_line + headers + body)
            await writer.drain()
        except Exception as e:
            logger.debug(f'{type(self).__name__} handler error: {e}')
        finally:
            await close_writer(writer)
