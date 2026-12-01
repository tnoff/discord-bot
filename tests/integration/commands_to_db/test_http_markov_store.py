'''Tests for HttpMarkovStore — against a real DatabaseHttpServer.

Same shape and same reasoning as tests/clients/test_http_guild_analytics_store:
both halves go through aiohttp's TestServer + TestClient, and the store behind
the server is the real MarkovClient on a real SQLite database, so what is asserted is that
the two implementations of one Protocol are interchangeable rather than that a
fake agrees with itself.
'''
# NOTE: test names here deliberately avoid being exactly 40 characters long.
# trufflehog's Lob detector matches `test_` + 35 chars, so a 40-char test
# function name is reported as a VERIFIED secret and fails pr-check:secrets.
from datetime import datetime, timezone
from functools import partial

import pytest
from aiohttp.test_utils import TestClient, TestServer


from discord_core.interfaces.database_protocols import MarkovStore
from discord_core.types.markov import MarkovChannelEntry, MarkovMessageWrite

from discord_commands.clients.http_markov_store import HttpMarkovStore
from discord_db.clients.markov_client import MarkovClient
from discord_db.servers.database_server import DatabaseHttpServer

from testing.fakes.recording_store import RecordingStoreBase
from testing.db_helpers import fake_engine  #pylint:disable=unused-import
from testing.db_helpers import async_mock_session
from testing.api_paths import under

GUILD_ID = 606
CHANNEL_ID = 707


class _RecordingStore(RecordingStoreBase):
    '''MarkovStore stand-in that records calls and can fail on demand.'''

    async def list_channels(self):
        self._record('list_channels')
        return []

    async def list_guild_channel_ids(self, guild_id):
        self._record('list_guild_channel_ids', guild_id)
        return []

    async def get_channel(self, guild_id, channel_id):
        self._record('get_channel', guild_id, channel_id)
        return None

    async def add_channel(self, guild_id, channel_id):
        self._record('add_channel', guild_id, channel_id)
        return MarkovChannelEntry(id=1, channel_id=channel_id, server_id=guild_id,
                                  last_message_id=None)

    async def remove_channel(self, guild_id, channel_id):
        self._record('remove_channel', guild_id, channel_id)
        return True

    async def reset_channel(self, guild_id, channel_id):
        self._record('reset_channel', guild_id, channel_id)
        return True

    async def save_messages(self, guild_id, channel_id, messages):
        self._record('save_messages', guild_id, channel_id, messages)
        return len(messages)

    async def generate_words(self, guild_id, count, first_word=None):
        self._record('generate_words', guild_id, count, first_word)
        return []

    async def prune_relations_before(self, cutoff):
        self._record('prune_relations_before', cutoff)
        return True


def _live_store(fake_engine) -> MarkovClient:  #pylint:disable=redefined-outer-name
    '''Build the real in-process store over the test engine.'''
    return MarkovClient(partial(async_mock_session, fake_engine))


def _message(pairs, message_id, hour=0) -> MarkovMessageWrite:
    '''Build one message write.'''
    return MarkovMessageWrite(
        word_pairs=pairs, last_message_id=message_id,
        message_timestamp=datetime(2026, 6, 1, hour, tzinfo=timezone.utc))


def test_http_markov_satisfies_the_protocol():
    '''HttpMarkovStore is a structural MarkovStore.'''
    assert isinstance(HttpMarkovStore('http://db:8085'), MarkovStore)


@pytest.mark.asyncio
async def test_channel_lifecycle_over_the_wire(fake_engine):  #pylint:disable=redefined-outer-name
    '''Add, read, list and remove a channel, all through HTTP against real rows.'''
    server = DatabaseHttpServer(markov_store=_live_store(fake_engine))
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpMarkovStore(str(tc.make_url('')), session=tc.session)

        added = await client.add_channel(GUILD_ID, CHANNEL_ID)
        assert isinstance(added, MarkovChannelEntry)
        assert added.channel_id == CHANNEL_ID
        assert added.server_id == GUILD_ID

        fetched = await client.get_channel(GUILD_ID, CHANNEL_ID)
        assert fetched.id == added.id
        assert await client.list_guild_channel_ids(GUILD_ID) == [CHANNEL_ID]
        assert [entry.channel_id for entry in await client.list_channels()] == [CHANNEL_ID]

        assert await client.remove_channel(GUILD_ID, CHANNEL_ID) is True
        assert await client.get_channel(GUILD_ID, CHANNEL_ID) is None
        assert await client.remove_channel(GUILD_ID, CHANNEL_ID) is False


@pytest.mark.asyncio
async def test_an_untracked_channel_is_none_not_an_error(fake_engine):  #pylint:disable=redefined-outer-name
    '''"Not tracked" is an answer, and it arrives as a 200 with a null result.

    The rule the whole envelope exists for: a 404 here would be retried three
    times to be told the same thing, and its body would be discarded by
    raise_for_status().
    '''
    server = DatabaseHttpServer(markov_store=_live_store(fake_engine))
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpMarkovStore(str(tc.make_url('')), session=tc.session)
        assert await client.get_channel(GUILD_ID, CHANNEL_ID) is None
        assert await client.reset_channel(GUILD_ID, CHANNEL_ID) is False
        assert await client.save_messages(GUILD_ID, CHANNEL_ID, []) is None
        assert not await client.list_channels()

        response = await tc.post(under('discord_db', '/database/markov/get_channel'),
                                 json={'guild_id': GUILD_ID, 'channel_id': CHANNEL_ID})
        assert response.status == 200
        assert (await response.json())['result'] is None


@pytest.mark.asyncio
async def test_word_pairs_survive_the_json_round_trip(fake_engine):  #pylint:disable=redefined-outer-name
    '''Pairs are tuples in python and arrays in JSON, and must come back usable.

    The one shape in this group with a real wire hazard: `List[Tuple[str, str]]`
    serialises to a list of two-element lists, and a chain built from lists that
    were meant to be pairs would generate silently wrong sentences rather than
    fail.
    '''
    server = DatabaseHttpServer(markov_store=_live_store(fake_engine))
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpMarkovStore(str(tc.make_url('')), session=tc.session)
        await client.add_channel(GUILD_ID, CHANNEL_ID)
        saved = await client.save_messages(GUILD_ID, CHANNEL_ID, [
            _message([('hello', 'world'), ('world', 'again')], 11),
        ])
        assert saved == 1
        words = await client.generate_words(GUILD_ID, 5, first_word='hello')

    assert words[:2] == ['hello', 'world']


@pytest.mark.asyncio
async def test_the_prune_cutoff_keeps_its_utc_offset(fake_engine):  #pylint:disable=redefined-outer-name
    '''A tz-aware cutoff crosses as ISO text and is compared as tz-aware.

    A naive datetime on the pod side would compare against tz-aware column values
    and raise, or worse, silently prune by the wrong offset.
    '''
    server = DatabaseHttpServer(markov_store=_live_store(fake_engine))
    async with TestClient(TestServer(server.build_app())) as tc:
        client = HttpMarkovStore(str(tc.make_url('')), session=tc.session)
        await client.add_channel(GUILD_ID, CHANNEL_ID)
        await client.save_messages(GUILD_ID, CHANNEL_ID, [
            _message([('old', 'pair')], 1),
            _message([('new', 'pair')], 2, hour=12),
        ])
        assert await client.prune_relations_before(
            datetime(2026, 6, 1, 6, tzinfo=timezone.utc)) is True
        words = await client.generate_words(GUILD_ID, 5, first_word='old')
        survivors = await client.generate_words(GUILD_ID, 5, first_word='new')

    assert not words
    assert survivors[:1] == ['new']


@pytest.mark.asyncio
async def test_a_malformed_batch_is_rejected_up_front():
    '''A batch that is not MarkovMessageWrite-shaped gets 422, never the store.

    Not the error envelope: it never reached the database, and re-sending the
    same bytes cannot make it valid.
    '''
    store = _RecordingStore()
    async with TestClient(TestServer(DatabaseHttpServer(markov_store=store).build_app())) as tc:
        response = await tc.post(under('discord_db', '/database/markov/save_messages'), json={
            'guild_id': GUILD_ID, 'channel_id': CHANNEL_ID,
            'messages': [{'word_pairs': [['a', 'b']]}]})
        assert response.status == 422
        response = await tc.post(under('discord_db', '/database/markov/prune_relations_before'),
                                 json={'cutoff': 'not-a-timestamp'})
        assert response.status == 422

    assert not store.calls


@pytest.mark.asyncio
async def test_an_unconfigured_group_serves_no_routes():
    '''A store the server was not given registers nothing and answers 404.

    The cost of making the stores optional so each slice stays additive. 404 is
    a 4xx, which async_retry_broker_command propagates immediately rather than
    laddering, so a misconfigured pod fails loudly and fast rather than hanging
    for seven seconds per call.
    '''
    async with TestClient(TestServer(DatabaseHttpServer(markov_store=_RecordingStore()).build_app())) as tc:
        assert (await tc.post(under('discord_db', '/database/markov/list_channels'), json={})).status == 200
        assert (await tc.post(under('discord_db', '/database/guild_analytics/get_analytics'),
                              json={'guild_id': 1})).status == 404
