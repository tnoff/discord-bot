'''
A pod's API path, spelled the way the installed core serves it (#1297).

While a pod is still unversioned its routes are `/requests/...`; once it has moved they are
`/v1/requests/...`. A test that makes a raw HTTP request, or states the path a route should have,
names the pod and the unversioned path and lets this say which one is true, so the same test
passes before the pod moves, after it, and across the pin-bump between them. Reading the route
constant is better where there is one; this is for the places that mean to spell the wire path.
'''
from discord_core.routes import versions


def under(pod: str, path: str) -> str:
    '''`path` under `pod`'s version prefix, or as it is if the pod has not moved yet.'''
    if pod in versions.PENDING_VERSIONING:
        return path
    return versions.versioned(pod, path)
