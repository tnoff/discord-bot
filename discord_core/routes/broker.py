'''
The broker seam: every route `BrokerHttpServer` serves and the bot, downloader
and search pods call.

Imported by `servers/broker_server.py`, `clients/http_broker_client.py` and
`clients/http_player_session.py` — fanout 4 (bot, broker, downloader, search),
measured, not estimated.

Two incidents came out of these route strings being written twice, once in
`build_app()` and once as an inline f-string in the client, with no shared
symbol between them: the 2026-07-31 rolling-update skew and its 2026-08-03
steady-state sequel. See docs/findings/2026-07-31-discord-search-seam-deploy-skew.md.
The names below are that shared symbol.

`/sessions*` belongs here rather than with the database stores. It reads like a
persistence route, but `clients/http_player_session.py` is a MIXIN into
`HttpBrokerClient` and the handlers live in `broker_server.py` — it is the
broker seam, and filing it by name rather than by peer is a mistake that has
already been made once while scoping this work.
'''
from discord_core.routes import cache_corrupt, gateway_intents, guild_queue
from discord_core.routes import versions
from discord_core.routes.route import Route, collect

#: This pod's API prefix (routes/versions.py); every route here sits under it.
_API = versions.prefix('discord_broker')

# Request lifecycle.
REGISTER_REQUEST = Route('POST', _API + '/requests/{uuid}')
UPDATE_STATUS = Route('PUT', _API + '/requests/{uuid}/status')
CHECKOUT = Route('POST', _API + '/requests/{uuid}/checkout')
RELEASE = Route('POST', _API + '/requests/{uuid}/release')
REMOVE = Route('POST', _API + '/requests/{uuid}/remove')
DISCARD = Route('POST', _API + '/requests/{uuid}/discard')

# Download results.
REGISTER_DOWNLOAD = Route('POST', _API + '/downloads')
REGISTER_DOWNLOAD_DIRECT = Route('POST', _API + '/downloads/register')

#: The three result-poll routes v2 dropped (#1396). The broker's own workers take finished downloads and
#: resolved searches now, so nothing reads results back over HTTP: `results/next` was the commands pod's
#: pop, and the two `search-results` routes were the search pod's hand-back (the incidents in
#: docs/findings/2026-07-31-discord-search-seam-deploy-skew.md were about that pair). Still answered at
#: /v1, as their own routes (a route with no v2 twin is not aliased), until /v1 is retired; then this goes,
#: with the handlers, the queue types behind them and the specs that name it.
RESULT_POLL_V1_ONLY = {
    'next_result': Route('GET', '/v1/results/next'),
    'register_search_result': Route('POST', '/v1/search-results'),
    'next_search_result': Route('GET', '/v1/search-results/next'),
}

# The video cache.
CHECK_CACHE = Route('POST', _API + '/cache/check')
CACHE_CLEANUP = Route('POST', _API + '/cache/cleanup')
CACHE_COUNT = Route('GET', _API + '/cache/count')

# Bundles. LIST_BUNDLES is called with a `?guild_id=` query string the server
# reads from the query, not the path — the template stays bare, and the client
# appends. A query string is not part of the route.
LIST_BUNDLES = Route('GET', _API + '/bundles')
CREATE_BUNDLE = Route('POST', _API + '/bundles')
FINALIZE_BUNDLE = Route('POST', _API + '/bundles/{uuid}/finalize')
DELETE_BUNDLE = Route('DELETE', _API + '/bundles/{uuid}')
# Bundle routes the search pod uses once it expands a `!play` itself (#1356). Each is safe to repeat,
# because the search pod's queue items are redelivered after a lease lapses.
#   SET_BUNDLE_TOTAL: the number of tracks the bundle will receive. The broker finalizes the bundle when
#     that many have registered, which replaces the commands pod's finalize_bundle call after its loop.
#   STOP_BUNDLE: the play queue is full. Tracks registered on the bundle from now on are discarded.
#   FAIL_BUNDLE_INPUT: the input could not be expanded. The broker deletes the bundle and sends the
#     message to the bundle's channel through the dispatcher it already holds.
# CREATE_BUNDLE's body also takes an optional `uuid`; a bundle that already has it is returned as is.
SET_BUNDLE_TOTAL = Route('POST', _API + '/bundles/{uuid}/total')
STOP_BUNDLE = Route('POST', _API + '/bundles/{uuid}/stop')
FAIL_BUNDLE_INPUT = Route('POST', _API + '/bundles/{uuid}/input-failure')

# Player sessions, served by the broker. See the module docstring.
LIST_SESSIONS = Route('GET', _API + '/sessions')
SAVE_SESSION = Route('PUT', _API + '/sessions/{guild_id}')
DELETE_SESSION = Route('DELETE', _API + '/sessions/{guild_id}')

# The guild-queue, gateway-intent and corrupt-cache-object routes are part of this seam but defined in
# routes/guild_queue.py, routes/gateway_intents.py and routes/cache_corrupt.py; see there.
ALL = collect(globals()) + guild_queue.ALL + gateway_intents.ALL + cache_corrupt.ALL
