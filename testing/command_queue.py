'''
A command executor over fakeredis, for tests that need the commands pod's queue without a Redis server.

``make_claims`` shares one fake Redis between the workers it builds, so a test can play two pods (or one
pod before and after it died) over the same lists.
'''
import fakeredis.aioredis

from discord_core.clients.redis_client import RedisManager

from discord_commands.workers.command_claims import CommandClaims
from discord_commands.workers.command_executor import CommandExecutor


def fake_manager() -> RedisManager:
    '''A RedisManager over a fresh fake Redis.'''
    return RedisManager.from_client(fakeredis.aioredis.FakeRedis(decode_responses=True))


def make_claims(manager: RedisManager | None = None, worker_id: str = 'w1') -> CommandClaims:
    '''Claims for one worker; pass the same ``manager`` to play another worker over the same lists.'''
    return CommandClaims(manager or fake_manager(), worker_id)


class Notices:
    '''A notify callback that remembers what it was asked to say.'''

    def __init__(self):
        self.sent = []

    async def __call__(self, envelope, message):
        self.sent.append((envelope.guild_id, message))


def make_executor(handlers: dict, claims: CommandClaims | None = None, notify=None, **kwargs) -> CommandExecutor:
    '''An executor over fake Redis that tells nobody anything unless given a ``notify``.'''
    return CommandExecutor(handlers, claims or make_claims(), notify or Notices(), **kwargs)
