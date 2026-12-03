'''
The seam test helpers and the OpenAPI builder cope with a pod serving several API majors (#1297).

No pod serves two majors yet, so these run on a small app that answers the way core's
`register_seam_routes` does once `OLDER_MAJORS` lists a major: the changed route under both, an
unchanged route under both through one handler, and the unversioned twin a migrating pod keeps.
'''
from aiohttp import web

from discord_core.routes.route import Route
from testing.contracts.model import Contract, reply

from tests.routes._openapi import build_document
from tests.routes._seam_servers import bare, older_majors, served, served_every_spelling


async def _handler(_request):
    return web.Response()


PATHS = ['/v2/things', '/v1/things', '/things', '/v2/thing/{name}', '/v1/thing/{name}']


def _app() -> web.Application:
    app = web.Application()
    for path in PATHS:
        app.router.add_get(path, _handler)
    return app


def test_the_newest_major_is_the_served_spelling():
    assert served(_app()) == {('GET', '/v2/things'), ('GET', '/v2/thing/{name}')}


def test_older_majors_are_mapped_to_the_spelling_they_stand_in_for():
    assert older_majors(_app()) == {
        ('GET', '/v1/things'): ('GET', '/v2/things'),
        ('GET', '/v1/thing/{name}'): ('GET', '/v2/thing/{name}'),
    }


def test_the_unversioned_twin_is_not_an_older_major():
    assert ('GET', '/things') in served_every_spelling(_app())
    assert ('GET', '/things') not in older_majors(_app())


def test_a_pod_serving_one_major_has_no_older_majors():
    app = web.Application()
    app.router.add_get('/v1/things', _handler)
    assert served(app) == {('GET', '/v1/things')}
    assert older_majors(app) == {}


def test_bare_strips_whichever_major_it_is():
    assert bare('/v12/things') == '/things'


def _operations(summary: str) -> dict:
    return {Route('GET', '/v2/things'): Contract(summary, replies=(reply(200),))}


def test_an_unchanged_older_major_is_documented_from_the_newest_spec():
    older = {('GET', '/v1/things'): ('GET', '/v2/things')}
    document = build_document('toy', {('GET', '/v2/things')}, _operations('list things'), 'v2', older)
    assert set(document['paths']) == {'/v2/things', '/v1/things'}
    assert document['paths']['/v1/things']['get']['summary'] == 'list things'
    assert (document['paths']['/v1/things']['get']['operationId']
            != document['paths']['/v2/things']['get']['operationId'])


def test_a_changed_older_major_is_documented_from_its_own_spec():
    operations = _operations('list things')
    operations[Route('GET', '/v1/things')] = Contract('list things, as v1 answers', replies=(reply(200),))
    older = {('GET', '/v1/things'): ('GET', '/v2/things')}
    document = build_document('toy', {('GET', '/v2/things')}, operations, 'v2', older)
    assert document['paths']['/v1/things']['get']['summary'] == 'list things, as v1 answers'
    assert document['paths']['/v2/things']['get']['summary'] == 'list things'


def test_an_older_major_with_no_spec_is_an_error():
    older = {('GET', '/v1/other'): ('GET', '/v2/other')}
    try:
        build_document('toy', {('GET', '/v2/things')}, _operations('list things'), 'v2', older)
    except KeyError as error:
        assert '/v1/other' in str(error)
    else:
        raise AssertionError('a route with no spec rendered')
