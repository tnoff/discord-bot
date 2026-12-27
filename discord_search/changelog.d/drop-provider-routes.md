Stop serving `POST /v2/search/spotify` and `POST /v2/search/youtube`; the pod expands those playlists in process from its `!play` input worker, and nothing called the routes (#1254).
