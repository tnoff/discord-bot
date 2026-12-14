'''
The three result-poll routes broker API v2 dropped (#1396), whichever core is installed.

Before core 3.49.0 they are module constants of `routes/broker.py` and served at the current major; from it
they are the explicit `/v1` routes of `RESULT_POLL_V1_ONLY`. Tests and specs that name them read them here,
so they hold on the pinned core and on this checkout (CI runs the central tests on the pin and its probes on
the checkout). The shim goes with the pin bump that follows the release.
'''
from discord_core.routes import broker as broker_routes

_V1_ONLY = getattr(broker_routes, 'RESULT_POLL_V1_ONLY', None) or {
    name: getattr(broker_routes, constant) for name, constant in (
        ('next_result', 'NEXT_RESULT'), ('register_search_result', 'REGISTER_SEARCH_RESULT'),
        ('next_search_result', 'NEXT_SEARCH_RESULT'))}

NEXT_RESULT = _V1_ONLY['next_result']
REGISTER_SEARCH_RESULT = _V1_ONLY['register_search_result']
NEXT_SEARCH_RESULT = _V1_ONLY['next_search_result']
ALL = (NEXT_RESULT, REGISTER_SEARCH_RESULT, NEXT_SEARCH_RESULT)
