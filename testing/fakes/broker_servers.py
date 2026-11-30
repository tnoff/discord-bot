'''
The broker's own servers and queues, built over fakeredis or the in-memory doubles, for tests.

Built on `discord_broker`, so it is only for the broker's own tests and the central and gateway ones that drive
a broker in process; the core-only queue fakes are in `asyncio_queues.py`.
'''
import fakeredis.aioredis

from discord_core.clients.redis_client import RedisManager

from discord_broker.servers.broker_server import BrokerHttpServer
from discord_broker.workers.broker_registry import RedisBrokerRegistry
from discord_broker.workers.gateway_intents import GatewayIntentRegistry
from discord_broker.workers.guild_queue import GuildQueueBroker
from discord_broker.workers.guild_queue_registry import GuildQueueRegistry
from discord_broker.workers.redis_broker import RedisBroker

from testing.fakes.asyncio_queues import AsyncioDownloadResultQueue, AsyncioSearchResultQueue


def make_broker_http_server(broker, **kwargs):
    '''BrokerHttpServer over in-memory result queues unless the test passes its own.'''
    kwargs.setdefault('result_queue', AsyncioDownloadResultQueue())
    kwargs.setdefault('search_result_queue', AsyncioSearchResultQueue())
    if 'guild_queue' not in kwargs:
        kwargs['guild_queue'] = make_guild_queue_broker()
    if 'gateway_intents' not in kwargs:
        kwargs['gateway_intents'] = make_gateway_intents()
    return BrokerHttpServer(broker, **kwargs)


def make_gateway_intents():
    '''A GatewayIntentRegistry on a fresh fakeredis.

    Like the guild queue there is no asyncio stand-in: its behavior is Lua scripts, which only a
    Redis (or fakeredis) runs, so a double would test a different implementation.
    '''
    return GatewayIntentRegistry(
        RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True)))


def make_guild_queue_for(broker, dispatcher=None):
    '''A GuildQueueBroker over `broker` (any engine with get_entry/get_entries/checkout/release/
    remove), with its queue state on a fresh fakeredis.

    This is how the in-process test stack gets the real queue next to the AsyncioBroker double
    that holds the media entries.
    '''
    manager = RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))
    return GuildQueueBroker(broker, GuildQueueRegistry(manager), dispatcher)


def make_guild_queue_broker(bucket_name: str = 'test-bucket', dispatcher=None):
    '''A GuildQueueBroker over a RedisBroker on fakeredis -- the real engine, no Redis server.

    Unlike the AsyncioBroker double the rest of this module wraps, there is no asyncio stand-in
    for the guild queue: its behavior is Lua scripts, which only a Redis (or fakeredis) runs, so
    a double would test a different implementation.  Tests that need the media half of the
    broker too can reach it as `.broker`.
    '''
    manager = RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))
    broker = RedisBroker(RedisBrokerRegistry(manager), bucket_name=bucket_name)
    guild_queue = GuildQueueBroker(broker, GuildQueueRegistry(manager), dispatcher)
    guild_queue.broker = broker
    return guild_queue
