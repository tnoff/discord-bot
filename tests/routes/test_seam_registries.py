'''
Every seam's registry agrees with the server that serves it.

One parametrized module rather than five near-identical ones: five copies of this
comparison is exactly the duplication R0801 exists to catch, and it already fired
once during this work when two build_app() loops matched.

This is acceptance criterion three of docs/projects/http-seam-contract.md, applied
to all five seams. The broker seam has its own module as well
(test_broker_seam_contract.py), which keeps the incident fixture and the
client-source assertions specific to it.
'''
import re

import pytest

from discord_core.routes import media_search as media_search_routes
from discord_core.routes import database as database_routes
from discord_core.routes import broker as broker_routes
from discord_core.routes import queue_worker as queue_worker_routes
from discord_core.routes import dispatch as dispatch_routes
from discord_core.routes import commands as command_routes
from discord_core.routes import gateway_intents as gateway_intent_routes
from discord_core.routes import guild_queue as guild_queue_routes

from discord_core.clients.http_download_client import HttpDownloadClient
from discord_commands.clients.http_markov_store import HttpMarkovStore
from discord_commands.clients.http_playlist_store import HttpPlaylistStore
from discord_commands.clients.http_youtube_music_search_client import HttpYoutubeMusicSearchClient
from discord_search.servers.composite_server import CompositeHttpServer
from discord_search.servers.media_search_server import MediaSearchHttpServer
from discord_search.servers.youtube_music_search_server import YoutubeMusicSearchHttpServer

from discord_db.servers.database_server import DatabaseHttpServer

from tests.routes._seam_servers import SEAMS, served as _served
from testing.api_paths import under



@pytest.mark.parametrize('name,factory,expected,_image', SEAMS, ids=[s[0] for s in SEAMS])
def test_registry_and_router_agree(name, factory, expected, _image):
    '''Both directions, because they fail differently.

    A served route missing from the registry is one no client can name. A registry
    route the server never registers is a client call that will 404 -- which is
    the mechanism behind both incidents this project came out of.
    '''
    served = _served(factory().build_app())
    declared = {(route.method, route.template) for route in expected}
    assert served - declared == set(), f'{name}: served but not in the registry'
    assert declared - served == set(), f'{name}: in the registry but not served'


@pytest.mark.parametrize('name,factory,expected,_image', SEAMS, ids=[s[0] for s in SEAMS])
def test_every_server_serves_its_seam(name, factory, expected, _image):
    '''Every route a seam declares is one its server built into its router.'''
    served = _served(factory().build_app())
    for route in expected:
        assert (route.method, route.template) in served, f'{name}: {route.template}'


def test_the_two_queue_worker_pods_do_not_overlap():
    '''One registry, two prefixes, and they must stay disjoint.

    Both groups come from the same four-route shape, so a bug in at_prefix() that
    dropped the prefix would silently give both pods identical routes -- and the
    search pod already co-hosts /search/ytmusic with the media-search seam's
    /search/spotify, so a collision there is a startup failure rather than a
    quiet shadow.
    '''
    downloads = {r.template for r in queue_worker_routes.DOWNLOADS.all}
    ytmusic = {r.template for r in queue_worker_routes.YTMUSIC.all}
    assert downloads & ytmusic == set()
    assert queue_worker_routes.ALL == queue_worker_routes.DOWNLOADS.all + \
        queue_worker_routes.YTMUSIC.all

@pytest.mark.parametrize('registry', [
    broker_routes, command_routes, database_routes, dispatch_routes, gateway_intent_routes, guild_queue_routes,
    media_search_routes, queue_worker_routes,
], ids=lambda r: r.__name__.rsplit('.', 1)[-1])
def test_a_registry_declares_no_route_twice(registry):
    '''No duplicates WITHIN a seam. Across seams is a different question -- below.'''
    keys = [(route.method, route.template) for route in registry.ALL]
    assert len(keys) == len(set(keys))


def test_seams_are_separate_url_spaces_not_one():
    '''Route uniqueness is per-PEER, not global, and asserting otherwise is wrong.

    `POST /downloads` is declared by two registries and both are correct: the
    broker serves it for the bot to post download RESULTS to, and the downloader
    pod serves it as its submit route. Different pods, different Services,
    different base_url -- so they are distinct routes that happen to share a path.
    A global-uniqueness assertion fails on exactly this, and satisfying it would
    mean renaming a live cross-pod route: the skew-sensitive change this whole
    project exists to avoid.

    Pinned as a test so the property is recorded rather than rediscovered.
    '''
    broker_paths = {(r.method, r.template) for r in broker_routes.ALL}
    downloads_paths = {(r.method, r.template) for r in queue_worker_routes.DOWNLOADS.all}
    assert broker_paths & downloads_paths == {('POST', under('discord_broker', '/downloads'))}


def test_co_hosted_seams_do_not_collide():
    '''Where two seams DO share a pod, they must not overlap.

    The search pod fronts media_search (/search/spotify, /search/youtube) and the
    queue-worker ytmusic group (/search/ytmusic*) on one bind via
    CompositeHttpServer. That is the one place a duplicate path is a real
    collision, and aiohttp refuses it at startup rather than shadowing it -- so
    this guards the pod coming up at all.
    '''
    media = {(r.method, r.template) for r in media_search_routes.ALL}
    ytmusic = {(r.method, r.template) for r in queue_worker_routes.YTMUSIC.all}
    assert media & ytmusic == set()
    composite = CompositeHttpServer([MediaSearchHttpServer(),
                                     YoutubeMusicSearchHttpServer(object())])
    assert media | ytmusic <= _served(composite.build_app())


def test_a_bare_database_pod_serves_no_store_routes():
    '''The conditional groups, from the other end: a pod with no stores serves
    no store route, so the registry describes the tier and the router describes the pod.'''
    assert _served(DatabaseHttpServer().build_app()) == set()


def test_database_bind_rejects_a_handler_mismatch():
    '''bind() is what makes a missing handler a startup failure rather than a 404.

    On this seam a 404 already means "that store is not configured on this pod",
    a supported state -- so an unregistered route would surface as nothing at all.
    '''
    with pytest.raises(ValueError, match='no handler'):
        database_routes.GUILD_ANALYTICS.bind({'get_analytics': object()})
    with pytest.raises(ValueError, match='undefined'):
        database_routes.GUILD_ANALYTICS.bind({
            'get_analytics': object(), 'record_play': object(), 'nope': object(),
        })


# The exact wire paths, pinned. This is deliberately a restatement of the
# registries and that is the point -- it is the one assertion a single-source
# registry cannot make about itself.
#
# Found by mutation while writing this module: renaming '/block' to '/blokc' in
# routes/queue_worker.py failed NOTHING. Both sides derive from the registry, so
# they agreed on the wrong string, and every drift test compared them against each
# other and passed. Single-sourcing removes DISAGREEMENT; it cannot notice that
# the agreed value changed.
#
# That is a cross-pod protocol change with no local symptom -- the running peers
# still serve the old path, so it surfaces as a 404 during the next roll, which is
# the exact failure this project exists to prevent. The runtime subset check would
# eventually catch it; this catches it at PR time instead.
#
# A route genuinely being renamed means updating this list in the same commit, and
# accepting that the two pods are incompatible until both have rolled.
EXPECTED_WIRE_PATHS = {
    'broker': {
        'POST /requests/{uuid}', 'PUT /requests/{uuid}/status',
        'POST /requests/{uuid}/checkout', 'POST /requests/{uuid}/release',
        'POST /requests/{uuid}/remove', 'POST /requests/{uuid}/discard',
        'POST /downloads', 'POST /downloads/register',
        'POST /cache/check', 'POST /cache/cleanup', 'GET /cache/count', 'POST /cache/report-corrupt',
        'GET /bundles', 'POST /bundles', 'POST /bundles/{uuid}/finalize',
        'POST /bundles/{uuid}/total', 'POST /bundles/{uuid}/stop', 'POST /bundles/{uuid}/input-failure',
        'DELETE /bundles/{uuid}', 'GET /sessions', 'PUT /sessions/{guild_id}',
        'DELETE /sessions/{guild_id}',
        'POST /guilds/{guild_id}/queue', 'GET /guilds/{guild_id}/queue',
        'POST /guilds/{guild_id}/queue/remove', 'POST /guilds/{guild_id}/queue/bump',
        'POST /guilds/{guild_id}/queue/shuffle', 'POST /guilds/{guild_id}/queue/clear',
        'GET /guilds/{guild_id}/queue/state', 'POST /guilds/{guild_id}/claim',
        'POST /guilds/{guild_id}/playing/heartbeat', 'POST /guilds/{guild_id}/skip',
        'POST /guilds/{guild_id}/finish', 'GET /guilds/{guild_id}/history',
        'POST /guilds/{guild_id}/close', 'POST /guilds/{guild_id}/open',
        'POST /guilds/{guild_id}/intents', 'POST /gateways/{gateway_id}/intents/claim',
        'POST /intents/{intent_id}/result', 'GET /intents/{intent_id}/result',
    },
    'dispatch': {
        'POST /dispatch/send', 'POST /dispatch/delete',
        'POST /dispatch/update_mutable', 'POST /dispatch/remove_mutable',
        'POST /dispatch/update_mutable_channel', 'POST /dispatch/fetch_history',
        'POST /dispatch/fetch_emojis', 'GET /dispatch/results/{request_id}',
        'POST /dispatch/fetch_roles', 'POST /dispatch/fetch_member',
        'POST /dispatch/fetch_role_members', 'POST /dispatch/change_member_role',
    },
    'media_search': {'POST /search/input'},
    'queue_worker': {
        'POST /downloads', 'POST /downloads/clear', 'POST /downloads/block',
        'POST /search/ytmusic/clear',
        'POST /search/ytmusic/block',
    },
}


_POD_OF_SEAM = {'broker': 'discord_broker', 'dispatch': 'discord_dispatcher',
                'media_search': 'discord_search', 'commands': 'discord_commands'}


def _on_the_wire(seam: str, entry: str) -> str:
    '''`METHOD /path` as the installed core serves it: the path under its pod's API version.

    The expectations above are written as the unversioned paths a route was first given, so the
    list reads as the protocol and not as a prefix; the queue-worker seam is two pods, told apart
    by the path.'''
    method, path = entry.split(' ', 1)
    pod = _POD_OF_SEAM.get(seam) or ('discord_downloader' if path.startswith('/downloads')
                                     else 'discord_search')
    return f'{method} {under(pod, path)}'

#: Routes this checkout's core no longer lists but the pinned one still does; the pin bump that follows the release
#: takes this away.
_DROPPED_STILL_IN_THE_PIN = {'POST /v*/search/ytmusic'}


def _no_major(path: str) -> str:
    '''`path` without its API major.'''
    return re.sub(r'/v\d+(?=/)', '/v*', path)


@pytest.mark.parametrize('seam,registry', [
    ('broker', broker_routes), ('dispatch', dispatch_routes),
    ('media_search', media_search_routes), ('queue_worker', queue_worker_routes),
])
def test_wire_paths_are_unchanged(seam, registry):
    '''A rename here is a cross-pod protocol change, not a refactor.'''
    # Without the API major: a route held at an older major beside its pod's current one (ytmusic submit, #1254)
    # keeps its path in the pinned core and moves in this checkout's, and what is checked here is the protocol.
    actual = {_no_major(f'{r.method} {r.template}') for r in registry.ALL} - _DROPPED_STILL_IN_THE_PIN
    assert actual == {_no_major(_on_the_wire(seam, entry)) for entry in EXPECTED_WIRE_PATHS[seam]}


def test_the_commands_seam_is_one_parameterised_post_and_the_teardown():
    '''One route for every command, so a new command is not a seam change (routes/commands.py), and
    the guild teardown the gateway asks of the same pod.'''
    assert [f'{r.method} {r.template}' for r in command_routes.ALL] == [
        _on_the_wire('commands', 'POST /commands/{command}'),
        _on_the_wire('commands', 'POST /guilds/{guild_id}/teardown')]


def test_database_wire_paths_are_unchanged():
    '''Checked by group and shape rather than by listing 33 strings: every route is
    a POST at /database/<group>/<name>, so the group names and per-group counts are
    what a rename would move.'''
    assert {g.name: len(g.all) for g in database_routes.GROUPS} == {
        'guild_analytics': 2, 'markov': 5, 'playlist': 16, 'video_cache': 4,
    }
    # The catalog routes /v3 dropped are still answered at /v2, as a group of their own, until it is retired.
    assert [route.template for route in database_routes.VIDEO_CACHE_V2.all] == [
        f'/v2/database/video_cache/{name}' for name in (
            'iterate_file', 'get_webpage_url_item', 'remove_video_cache', 'ready_remove',
            'get_deletable_entries', 'get_cache_count')]
    for group in database_routes.GROUPS:
        for name, route in group.routes.items():
            assert route.method == 'POST'
            assert route.template == under('discord_db', f'/database/{group.name}/{name}')


@pytest.mark.parametrize('client_cls,group', [
    (HttpDownloadClient, queue_worker_routes.DOWNLOADS),
    (HttpYoutubeMusicSearchClient, queue_worker_routes.YTMUSIC),
])
def test_queue_worker_clients_claim_only_their_peer(client_cls, group):
    '''ROUTES_CALLED is one group, never the whole seam.

    The queue-worker registry covers two pods. A downloader client that declared
    all eight routes would have its subset check demand /search/ytmusic of the
    downloader pod, which correctly does not serve it -- turning a healthy peer
    into a permanent breach. Same trap on the database seam, where the groups are
    configured per pod.
    '''
    assert client_cls.ROUTES_CALLED == group.all
    assert client_cls.ROUTES is group
    other = (queue_worker_routes.YTMUSIC if group is queue_worker_routes.DOWNLOADS
             else queue_worker_routes.DOWNLOADS)
    assert set(client_cls.ROUTES_CALLED) & set(other.all) == set()


@pytest.mark.parametrize('store_cls,group', [
    (HttpMarkovStore, database_routes.MARKOV),
    (HttpPlaylistStore, database_routes.PLAYLIST),
])
def test_store_clients_claim_only_their_group(store_cls, group):
    '''A markov client must not demand its peer serve the playlist routes -- a db
    pod legitimately serves a subset, so requiring all 33 would fire the subset
    check against a correctly-configured peer.'''
    assert store_cls.ROUTES_CALLED == group.all
    assert store_cls.ROUTE_PREFIX == group.prefix
