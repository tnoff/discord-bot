'''Tests for the queue-worker, media-search, commands, guild-teardown, database and contract route registries.'''
import pytest
from aiohttp import web

from discord_core.routes import commands, contract, guild_teardown, media_search, queue_worker
from discord_core.routes.database import DatabaseGroup, GROUPS, MARKOV, MARKOV_V1_ONLY, ROUTE_PREFIX
from discord_core.routes.route import Route
from discord_core.types.database_requests import REQUESTS

from testing.api_paths import under


def test_queue_worker_prefixes_build_the_four_routes():
    '''at_prefix hangs submit, clear, block and status off one prefix'''
    routes = queue_worker.at_prefix('/x')
    assert routes.submit == Route('POST', '/x')
    assert routes.clear == Route('POST', '/x/clear')
    assert routes.block == Route('POST', '/x/block')
    assert routes.status == Route('GET', '/x/status')
    assert routes.prefix == '/x'
    assert routes.all == (routes.submit, routes.clear, routes.block, routes.status)


def test_queue_worker_serves_downloads_and_ytmusic_prefixes():
    '''The registry lists eight routes across the two pods, with no overlap'''
    assert queue_worker.DOWNLOADS.prefix == under('discord_downloader', '/downloads')
    assert queue_worker.YTMUSIC.prefix == under('discord_search', '/search/ytmusic')
    assert len(queue_worker.ALL) == 8
    assert len(set(queue_worker.ALL)) == 8


def test_media_search_registry_lists_the_provider_and_input_routes():
    '''Spotify and YouTube expansion and the `!play` input are POSTs under /search, collected in order'''
    assert media_search.SPOTIFY == Route('POST', under('discord_search', '/search/spotify'))
    assert media_search.YOUTUBE == Route('POST', under('discord_search', '/search/youtube'))
    assert media_search.INPUT == Route('POST', under('discord_search', '/search/input'))
    assert media_search.ALL == (media_search.SPOTIFY, media_search.YOUTUBE, media_search.INPUT)


def test_media_search_routes_do_not_collide_with_ytmusic():
    '''Both seams share the search pod, so no route may appear in both'''
    assert not set(media_search.ALL) & set(queue_worker.ALL)


def test_commands_registry_forwards_every_command_through_one_route():
    '''One POST carries every command by name, and the teardown route rides in the same registry'''
    assert commands.FORWARD_COMMAND == Route('POST', under('discord_commands', '/commands/{command}'))
    assert guild_teardown.TEARDOWN_GUILD == Route('POST', under('discord_commands', '/guilds/{guild_id}/teardown'))
    assert guild_teardown.ALL == (guild_teardown.TEARDOWN_GUILD,)
    assert commands.ALL == (commands.FORWARD_COMMAND, guild_teardown.TEARDOWN_GUILD)


def test_database_group_prefix_and_routes():
    '''A group exposes its prefix and its routes in definition order'''
    assert MARKOV.prefix == f'{ROUTE_PREFIX}/markov'
    assert MARKOV.all[0] == Route('POST', under('discord_db', '/database/markov/list_guild_channel_ids'))
    assert [group.name for group in GROUPS] == ['guild_analytics', 'markov', 'playlist', 'video_cache']


def test_database_group_bind_pairs_routes_with_handlers():
    '''bind keys each handler by its Route when the names match exactly'''
    group = DatabaseGroup('demo', {'one': Route('POST', '/database/demo/one'),
                                   'two': Route('POST', '/database/demo/two')})

    async def handler():
        '''Do nothing.'''

    bound = group.bind({'one': handler, 'two': handler})
    assert bound == {Route('POST', '/database/demo/one'): handler, Route('POST', '/database/demo/two'): handler}


def test_database_group_bind_names_missing_and_unknown_handlers():
    '''A mismatch raises ValueError that says which side is wrong'''
    group = DatabaseGroup('demo', {'one': Route('POST', '/database/demo/one')})

    async def handler():
        '''Do nothing.'''

    with pytest.raises(ValueError) as caught:
        group.bind({'extra': handler})
    message = str(caught.value)
    assert "database group 'demo' handler mismatch" in message
    assert "no handler for ['one']" in message
    assert "handler for undefined ['extra']" in message


def test_contract_encode_and_decode_round_trip_sorted():
    '''encode sorts for stable diffing and decode recovers the set'''
    routes = {('POST', '/b'), ('GET', '/a')}
    payload = contract.encode(routes)
    assert payload == {'routes': [{'method': 'GET', 'template': '/a'},
                                  {'method': 'POST', 'template': '/b'}]}
    assert contract.decode(payload) == routes


def test_contract_decode_tolerates_malformed_payloads():
    '''Garbage in gives an empty set, and bad entries are skipped'''
    assert contract.decode('nope') == set()
    assert contract.decode({'routes': 'nope'}) == set()
    assert contract.decode({'routes': [{'method': 'GET'}, 3, {'method': 'GET', 'template': '/ok'}]}) == {
        ('GET', '/ok')}


def test_contract_served_routes_reads_the_built_router():
    '''served_routes returns (method, canonical template) from the live app'''
    async def handler(_request):
        '''Return an empty response.'''
        return web.Response()

    app = web.Application()
    app.router.add_get('/things/{id}', handler)
    served = contract.served_routes(app)
    assert ('GET', '/things/{id}') in served
    assert all(method != 'HEAD' or template == '/things/{id}' for method, template in served)


def test_the_four_markov_routes_v2_dropped_are_answered_only_at_v1():
    '''#1358: the markov loop was their only caller and runs in the db pod now. They are no longer routes of the
    seam, so the clients cannot build them, but /v1 keeps answering them as their own routes until it is retired.'''
    assert sorted(MARKOV_V1_ONLY) == ['list_channels', 'prune_relations_before', 'reset_channel', 'save_messages']
    for name, route in MARKOV_V1_ONLY.items():
        assert route == Route('POST', f'/v1/database/markov/{name}')
        assert name not in MARKOV.routes
        assert ('markov', name) not in REQUESTS
