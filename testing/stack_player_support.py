'''A music player over the real guild queue, for the tests that need what the queue does.'''
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from discord_gateway.cogs.music_helpers.music_player import MusicPlayer

from testing.fakes.asyncio_broker import AsyncioBroker
from testing.fakes.asyncio_broker_client import AsyncioBrokerClient
from testing.fakes.broker_servers import make_guild_queue_for
from testing.music_player_support import GATEWAY_ID


@contextmanager
def with_music_player(fake_context, bucket_name=None, queue_max_size=10, disconnect_timeout=0.05, **kwargs): #pylint:disable=redefined-outer-name
    '''
    A player over a real broker client: the actual guild queue (on fakeredis) next to the
    AsyncioBroker double that holds the media entries. What the player claims is what a test queued.
    '''
    with TemporaryDirectory() as tmp_dir:
        engine = AsyncioBroker(bucket_name=bucket_name)
        broker = AsyncioBrokerClient(engine, guild_queue=make_guild_queue_for(engine))
        yield MusicPlayer(fake_context['bot'], fake_context['guild'], fake_context['channel'], {},
                          queue_max_size, disconnect_timeout, Path(tmp_dir), broker, GATEWAY_ID,
                          bucket_name=bucket_name, **kwargs)
