'''
The seven served surfaces of the six seams, and how to build each one.

Extracted so the registry/router drift test and the OpenAPI generator read ONE
table. They ask the same question -- what does this server actually serve -- and
two copies of the answer is the shape this whole project exists to remove.

**Seven entries for six seams.** `queue_worker` is a route shape rather than a
pod: it is subclassed at `/downloads` on the downloader and `/search/ytmusic` on
the search pod, with disjoint route sets. A table that walked the seam once would
leave whichever pod it skipped entirely unchecked -- the gap the project spec's
own route inventory had when it counted that class once and reported 4 routes
instead of 8.

The factories take `object()` stubs for their dependencies on purpose. Nothing
here calls a handler; the question is only which routes get registered, and a
server that needed a real store to answer that would be a server whose route set
depends on runtime state.
'''
import re

from discord_core.routes import media_search as media_search_routes
from discord_core.routes import database as database_routes
from discord_core.routes import broker as broker_routes
from discord_core.routes import queue_worker as queue_worker_routes
from discord_core.routes import dispatch as dispatch_routes
from discord_core.routes import commands as command_routes

from discord_commands.servers.commands_server import CommandsHttpServer

from discord_db.servers.database_server import DatabaseHttpServer
from discord_search.servers.media_search_server import MediaSearchHttpServer
from discord_search.servers.youtube_music_search_server import YoutubeMusicSearchHttpServer

from discord_dispatcher.servers.dispatch_server import DispatchHttpServer

from discord_downloader.servers.download_server import DownloadHttpServer

from testing.fakes.broker_servers import make_broker_http_server
from testing.fakes.asyncio_broker import AsyncioBroker


def fully_configured_database():
    '''A db pod with every store, so its route set is the whole registry.

    The groups are conditional, so this is the only configuration whose served set
    equals ALL -- which is why the advertisement is a runtime read and any caller
    of this table has to say which pod shape it is asserting about.
    '''
    return DatabaseHttpServer(guild_analytics_store=object(), markov_store=object(),
                              playlist_store=object(), video_cache_store=object())


#: Routes this checkout's core no longer lists but the pinned one still does: the broker's five unused routes, which
#: /v3 dropped and /v2 is retired with (#1254). The pin bump that follows the release takes this away.
DROPPED_STILL_IN_THE_PIN = frozenset({
    ('POST', '/v2/requests/{uuid}/checkout'), ('POST', '/v2/requests/{uuid}/release'),
    ('POST', '/v2/requests/{uuid}/remove'), ('POST', '/v2/cache/cleanup'), ('GET', '/v2/cache/count')})


def in_this_core(routes) -> tuple:
    '''`routes` without the ones this checkout's core dropped and the pinned one still lists.'''
    return tuple(route for route in routes if (route.method, route.template) not in DROPPED_STILL_IN_THE_PIN)


# (surface name, server factory, the routes that server should serve, serving image)
SEAMS = [
    ('broker', lambda: make_broker_http_server(AsyncioBroker()),
     in_this_core(broker_routes.ALL), 'discord-broker'),
    ('commands', lambda: CommandsHttpServer(object(), object()),
     command_routes.ALL, 'discord-commands'),
    ('database', fully_configured_database, database_routes.ALL, 'discord-db'),
    ('dispatch', lambda: DispatchHttpServer(object(), object()), dispatch_routes.ALL,
     'discord-dispatcher'),
    ('media_search', MediaSearchHttpServer, media_search_routes.ALL,
     'discord-search'),
    ('queue_worker/downloads', lambda: DownloadHttpServer(object()),
     queue_worker_routes.DOWNLOADS.all, 'discord-downloader'),
    ('queue_worker/ytmusic', lambda: YoutubeMusicSearchHttpServer(object()),
     queue_worker_routes.YTMUSIC.all, 'discord-search'),
]


_PREFIX = re.compile(r'^/v(\d+)(?=/)')


def bare(path: str) -> str:
    '''`path` without its `/v<major>` prefix: the unversioned spelling, or the path itself.'''
    return _PREFIX.sub('', path)


def _major(path: str) -> int:
    '''The major a path is spelled under; 0 for the unversioned spelling.'''
    match = _PREFIX.match(path)
    return int(match.group(1)) if match else 0


def served_every_spelling(app) -> set:
    '''Every seam route `app` answers, the unversioned spelling a migrating pod keeps included:
    the router's real contents minus HEAD (an add_get affordance).'''
    return {(route.method, route.resource.canonical) for route in app.router.routes() if route.method != 'HEAD'}


def _newest(entries: set) -> dict:
    '''(method, unversioned path) -> the entry spelled under the highest major served.'''
    newest = {}
    for method, path in entries:
        key = (method, bare(path))
        if key not in newest or _major(path) > _major(newest[key][1]):
            newest[key] = (method, path)
    return newest


def served(app) -> set:
    '''The seam routes `app` serves, one spelling each: the newest major's.

    A pod answers a route under every spelling it still honours: the bare one while it migrates
    (core's routes/versions.py), and each older major it keeps beside the current one. The registry
    and the documents name the newest spelling, so the rest are dropped here.
    `served_every_spelling` is the unfiltered view and `older_majors` the older-major entries.
    '''
    return set(_newest(served_every_spelling(app)).values())


def older_majors(app) -> dict:
    '''Each older-major spelling `app` serves, mapped to the newest spelling of the same route.

    Only prefixed spellings: the unversioned twin of a migrating pod is not an API major.
    '''
    entries = served_every_spelling(app)
    newest = _newest(entries)
    return {(method, path): newest[(method, bare(path))]
            for method, path in entries
            if _major(path) and (method, path) != newest[(method, bare(path))]}
