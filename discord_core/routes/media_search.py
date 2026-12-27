'''
The media-search seam: the `!play` input route the search pod serves and the commands pod calls.

Imported by `servers/media_search_server.py` and `clients/http_media_search_client.py` -- fanout 2
(commands, search).

**Two servers share the `/search` space and they are different seams.** This one serves `/search/input`;
`YoutubeMusicSearchHttpServer` serves `/search/ytmusic` from the queue-worker registry. Both run in the SAME
search pod behind a `CompositeHttpServer`, so the pod's advertisement lists routes from two registries. Adding a
route here that starts `/search/ytmusic` would collide at startup rather than quietly shadow, which is the
behaviour worth having.

The provider-expansion routes (`/search/spotify`, `/search/youtube`) were removed once nothing called them: the
search pod expands a Spotify or YouTube playlist in process, from its own `!play` input worker.
'''
from discord_core.routes import versions
from discord_core.routes.route import Route, collect

# Kept as a named constant because both sides derive route names from it, and the
# client's public methods are named after the suffixes.
ROUTE_PREFIX = versions.versioned('discord_search', '/search')

# A `!play` input for the search pod to expand and queue track by track (#1356). It answers 202 once the
# input is stored; the expansion itself happens off the request.
INPUT = Route('POST', f'{ROUTE_PREFIX}/input')

ALL = collect(globals())
