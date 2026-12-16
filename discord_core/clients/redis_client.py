import redis
import redis.asyncio as aioredis
from redis.asyncio.retry import Retry
from redis.asyncio.sentinel import Sentinel
from redis.backoff import ExponentialBackoff


# Ceiling on pooled connections per process. This is redis-py's own default, set explicitly so the
# limit is visible here rather than inherited (and shifted by a library upgrade). The dispatcher's
# workers each hold one blocking dequeue open, and the rest is shared by everything else in the pod.
DEFAULT_MAX_CONNECTIONS = 100


# How long one command may wait for Redis to answer. redis-py's own default is 5s, which a blocking
# command (BLPOP in WakeSignal) with a wait of 5s or more runs into: the client gives up on the read
# just before the server's timeout reply, and the retry policy repeats it. Blocking waits must stay
# below this; WakeSignal clamps to it.
SOCKET_TIMEOUT_SECONDS = 30


def _resilience_kwargs(max_connections: int = DEFAULT_MAX_CONNECTIONS) -> dict:
    '''Connection kwargs shared by the direct-URL and Sentinel connection paths.

    These let a transient primary blip (a Valkey failover or a restart) self-heal
    instead of surfacing an unhandled ConnectionError:
      - retry: exponential backoff, up to 3 attempts per command
      - retry_on_error: retry commands that hit a connection/timeout error
      - health_check_interval: proactively ping idle connections
      - socket_keepalive / socket_connect_timeout: detect dead sockets fast
      - socket_timeout: bound a read, explicitly (see SOCKET_TIMEOUT_SECONDS)
    On the Sentinel path a retried command also re-resolves the primary, so a
    promotion is transparent to callers.
    '''
    return {
        'max_connections': max_connections,
        'decode_responses': True,
        'retry': Retry(ExponentialBackoff(), 3),
        'retry_on_error': [redis.exceptions.ConnectionError, redis.exceptions.TimeoutError],
        'health_check_interval': 30,
        'socket_keepalive': True,
        'socket_connect_timeout': 5,
        'socket_timeout': SOCKET_TIMEOUT_SECONDS,
    }


class RedisManager:
    '''Owns one shared async Redis connection for a process.

    Two connection modes:
      - direct URL (``url``): local/dev or a single Valkey endpoint.
      - Sentinel (``sentinels`` + ``service_name``): prod HA — the client asks
        Sentinel for the current primary on every connection, so a failover is
        transparent to callers.
    '''

    def __init__(self, url: str | None = None, *,
                 sentinels: list[tuple[str, int]] | None = None,
                 service_name: str | None = None,
                 max_connections: int = DEFAULT_MAX_CONNECTIONS):
        self._url = url
        self._max_connections = max_connections
        self._sentinels = sentinels
        self._service_name = service_name
        self._sentinel: Sentinel | None = None
        self._client: aioredis.Redis | None = None

    @property
    def client(self) -> aioredis.Redis:
        '''Return the shared Redis client. Raises if start() has not been called.'''
        if self._client is None:
            raise RuntimeError('RedisManager has not been started')
        return self._client

    async def start(self) -> None:
        '''Open the Redis connection (direct URL, or the primary behind Sentinel).'''
        if self._sentinels:
            self._sentinel = Sentinel(
                self._sentinels,
                sentinel_kwargs={'socket_connect_timeout': 5, 'socket_keepalive': True},
            )
            self._client = self._sentinel.master_for(self._service_name, **_resilience_kwargs(self._max_connections))
        else:
            self._client = aioredis.from_url(self._url, **_resilience_kwargs(self._max_connections))

    async def close(self) -> None:
        '''Close the Redis connection, and any Sentinel connections, if open.'''
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        if self._sentinel is not None:
            for sentinel_conn in self._sentinel.sentinels:
                await sentinel_conn.aclose()
            self._sentinel = None

    @classmethod
    def from_client(cls, client: aioredis.Redis) -> 'RedisManager':
        '''Create a RedisManager wrapping an already-open client (useful in tests).'''
        manager = cls.__new__(cls)
        manager._url = None
        manager._max_connections = DEFAULT_MAX_CONNECTIONS
        manager._sentinels = None
        manager._service_name = None
        manager._sentinel = None
        manager._client = client
        return manager

    @classmethod
    def from_general_config(cls, general_config) -> 'RedisManager':
        '''Build a RedisManager from a GeneralConfig, preferring Sentinel HA.

        ``general_config.redis_sentinel`` (a RedisSentinelConfig) is duck-typed
        here to avoid a config import cycle.
        '''
        sentinel_config = general_config.redis_sentinel
        if sentinel_config is not None:
            return cls(sentinels=sentinel_config.sentinel_addrs(), service_name=sentinel_config.service_name)
        return cls(general_config.redis_url)
