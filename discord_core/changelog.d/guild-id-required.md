The playlist routes keyed by a row id now require `guild_id`, on their request models and on `PlaylistStore`: a request without one is refused with 422. Every caller sends it (#1431).
