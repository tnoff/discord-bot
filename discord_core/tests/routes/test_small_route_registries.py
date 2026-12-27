'''Tests for the queue-worker, media-search, commands, guild-teardown, database and contract route registries.'''
import pytest

from discord_core.routes import commands, guild_teardown, media_search, queue_worker
from discord_core.routes.database import DatabaseGroup, GROUPS, MARKOV, ROUTE_PREFIX
from discord_core.routes.route import Route

from testing.api_paths import under


def test_queue_worker_prefixes_build_the_three_routes():
    '''at_prefix hangs submit, clear and block off one prefix'''
    routes = queue_worker.at_prefix('/x')
    assert routes.submit == Route('POST', '/x')
    assert routes.clear == Route('POST', '/x/clear')
    assert routes.block == Route('POST', '/x/block')
    assert routes.prefix == '/x'
    assert routes.all == (routes.submit, routes.clear, routes.block)


def test_a_submit_route_held_at_an_older_major_keeps_its_own_path():
    '''clear and block hang off the prefix; submit sits where `submit_path` says, so it is not aliased'''
    routes = queue_worker.at_prefix('/v4/x', '/v3/x')
    assert routes.submit == Route('POST', '/v3/x')
    assert routes.clear == Route('POST', '/v4/x/clear')
    assert routes.prefix == '/v4/x'


def test_ytmusic_submit_is_only_answered_at_the_older_major():
    '''v4 dropped POST /search/ytmusic; /v3 still answers it until that major is retired'''
    assert queue_worker.YTMUSIC.submit == Route('POST', '/v3/search/ytmusic')
    assert queue_worker.YTMUSIC.clear.template == under('discord_search', '/search/ytmusic/clear')


def test_queue_worker_serves_downloads_and_ytmusic_prefixes():
    '''The registry lists six routes across the two pods, with no overlap'''
    assert queue_worker.DOWNLOADS.prefix == under('discord_downloader', '/downloads')
    assert queue_worker.YTMUSIC.prefix == under('discord_search', '/search/ytmusic')
    assert len(queue_worker.ALL) == 6
    assert len(set(queue_worker.ALL)) == 6


def test_media_search_registry_lists_the_input_route():
    '''The `!play` input is the one POST under /search this seam serves'''
    assert media_search.INPUT == Route('POST', under('discord_search', '/search/input'))
    assert media_search.ALL == (media_search.INPUT,)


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
