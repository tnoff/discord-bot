'''
Every route a pod serves is a server span in that pod's telemetry manifest.

A manifest is collected from the requests the pod's own tests make, so a route no test in the pod sends
is simply absent from it, and the generated telemetry docs then describe a pod that serves less than it
does. The db pod listed two of its 29 routes that way: its server was only ever driven from
`tests/integration`, whose runs belong to no manifest.

The routes a pod serves are read from the seam registries its server modules import
(`ci._seam_topology.serving_images`), not written down here, so a route added to a registry is
required of its pod's tests the moment it exists. The fix for a failure is a test in that pod's own
`tests/` that sends the request, then `--telemetry-update` to record it.
'''
import importlib
import re
from pathlib import Path

import pytest
import yaml

from ci._seam_topology import serving_images
from discord_core.routes.database import DatabaseGroup

ROOT = Path(__file__).resolve().parents[2]

SERVER_SPAN = re.compile(r'^(GET|POST|PUT|PATCH|DELETE) /')
#: The API major in a path. A pod's manifest is written by its own tests against the core it pins and this check
#: reads the routes of the checkout's core, so across a major bump the two spell the same route differently.
MAJOR = re.compile(r'/v\d+(?=/)')


def _served_by_pod() -> dict[str, set[str]]:
    '''{pod: {"METHOD /template"}} for every route each pod's servers register.

    A seam two pods share (the queue worker's, served by the downloader and by search) is split by the
    prefix each serves it at, so a pod is not asked for the other's routes.
    '''
    served: dict[str, set[str]] = {}
    for seam, images in serving_images().items():
        registry = importlib.import_module(f'discord_core.routes.{seam}')
        # `ALL` is the current major's routes; a group kept at an older major beside it is served all the same.
        routes = (*registry.ALL, *(route for value in vars(registry).values() if isinstance(value, DatabaseGroup)
                                    for route in value.all if route not in registry.ALL))
        for image, prefix in images.items():
            pod = image.removeprefix('discord-')
            served.setdefault(pod, set()).update(
                MAJOR.sub('/v*', f'{route.method} {route.template}') for route in routes if MAJOR.sub('/v*', prefix) in MAJOR.sub('/v*', route.template))
    return served


def _server_spans(pod: str) -> set[str]:
    '''The server-kind request spans in a pod's manifest. Client spans carry the same names.'''
    spans = yaml.safe_load((ROOT / f'discord_{pod}' / 'telemetry.yaml').read_text()).get('spans') or {}
    return {MAJOR.sub('/v*', name) for name, span in spans.items() if SERVER_SPAN.match(name)
            and 'server' in (span['kind'] if isinstance(span['kind'], list) else [span['kind']])}


SERVED = _served_by_pod()
#: The ytmusic submit route, which no pod serves any more but the pinned core's registry still lists; the pin bump
#: that follows the release takes this away (#1254).
SERVED['search'] -= {'POST /v*/search/ytmusic'}


@pytest.mark.parametrize('pod', sorted(SERVED))
def test_every_route_a_pod_serves_is_in_its_manifest(pod):
    missing = sorted(SERVED[pod] - _server_spans(pod))
    assert not missing, (f'{pod} serves {len(missing)} route(s) no test in discord_{pod}/tests sends, so its '
                         f'telemetry docs omit them: {missing}')


@pytest.mark.parametrize('pod', sorted(SERVED))
def test_no_route_in_a_manifest_is_one_the_pod_stopped_serving(pod):
    '''The updater keeps old spans, so a removed route would go on being documented as served.'''
    stale = sorted(_server_spans(pod) - SERVED[pod])
    assert not stale, f'{pod}: in the manifest but in no registry the pod serves: {stale}'
