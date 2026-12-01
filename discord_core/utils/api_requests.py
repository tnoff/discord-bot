'''
The one counter of pod-to-pod HTTP requests, counted at both ends (#1297).

A server counts each request it handles (`served`) and a client each call it makes (`called`), under
the route template and the API version the path carried. That is the data a migration is run from:
which clients still reach a pod over the unversioned path, and whether anything is left to retire.

One module-level instrument, for the reason http_client_base's response-invalid counter is one: OTel
keeps the first instrument registered under a name, so one built per client or per server would
leave all but one of them counting nowhere.
'''
from discord_core.routes.route import template_version
from discord_core.utils.otel import AttributeNaming, METER_PROVIDER, MetricNaming

SERVED = 'served'
CALLED = 'called'

_API_REQUESTS = METER_PROVIDER.create_counter(
    name=MetricNaming.API_REQUESTS.value,
    description='Pod-to-pod HTTP requests, by route, API version and which end counted them',
    unit='1',
)


def count_api_request(side: str, path: str, version: str | None = None) -> str:
    '''Count one request on `path` (the route template) and return the version it was under.

    `version` is given by a server, which knows which spelling of the route a request used; a client
    leaves it out and it is read off the path it called.
    '''
    version = version or template_version(path)
    _API_REQUESTS.add(1, {
        AttributeNaming.API_SIDE.value: side,
        AttributeNaming.PATH.value: path,
        AttributeNaming.API_VERSION.value: version,
    })
    return version
