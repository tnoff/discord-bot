'''The database seam's request bodies: every route has one, each says what its Protocol method takes, and
a malformed body is refused rather than read loosely.'''
import inspect

import pytest
from pydantic import ValidationError

from discord_core.routes import database as db_routes
from discord_core.types import database_requests as requests
from discord_core.types.database_requests import REQUESTS

from discord_core.tests.routes.test_database_route_models import store_protocol

ROUTES = [(group.name, route_name) for group in db_routes.GROUPS for route_name in group.routes]


def test_every_route_has_an_entry_and_nothing_else_does():
    '''The map is total over the registry, in both directions.'''
    assert sorted(REQUESTS) == sorted(ROUTES)


@pytest.mark.parametrize('group, route', ROUTES)
def test_a_request_model_is_the_arguments_of_the_method_the_route_is_named_for(group, route):
    '''Field names and which are optional come off the Protocol signature, so the wire cannot drift from it.'''
    parameters = {name: parameter for name, parameter in
                  inspect.signature(getattr(store_protocol(group), route)).parameters.items() if name != 'self'}
    model = REQUESTS[(group, route)]
    if model is None:
        assert not parameters
        return
    assert set(model.model_fields) == set(parameters)
    for name, field in model.model_fields.items():
        assert field.is_required() == (parameters[name].default is inspect.Parameter.empty), name


def test_generate_words_takes_no_seed_as_none():
    '''`!markov speak` with no seed is absent or null, never an error.'''
    assert requests.GenerateWordsRequest(guild_id=1, count=5).first_word is None
    assert requests.GenerateWordsRequest.model_validate({'guild_id': 1, 'count': 5, 'first_word': None}).first_word is None


def test_delete_by_index_accepts_the_first_position():
    '''Index 0 is the first item; a model that read it as missing would delete the wrong track.'''
    assert requests.DeleteItemByIndexRequest(playlist_id=1, index=0, guild_id=7).index == 0


def test_a_link_is_a_guild_an_object_key_and_an_optional_size():
    '''The size rides along when the caller knows it; eviction reads it off the link.'''
    assert requests.TouchLinkRequest(guild_id=1, cache_key='cache/a/b').size_bytes is None
    assert requests.TouchLinkRequest(guild_id=1, cache_key='cache/a/b', size_bytes=0).size_bytes == 0


def test_evict_links_defaults_to_the_limits_and_the_object_routes_take_keys_only():
    '''No guild on the key routes: a shard answers for the links it holds, so the caller asks each one.'''
    assert requests.EvictLinksRequest().evict_all is False
    assert set(requests.CacheKeysRequest.model_fields) == {'cache_keys'}


@pytest.mark.parametrize('model, body', [
    (requests.TouchLinkRequest, {'guild_id': 1}),
    (requests.TouchLinkRequest, {'cache_key': 'k'}),
    (requests.TouchLinkRequest, {'guild_id': 1, 'cache_key': 'k', 'size_bytes': 'big'}),
    (requests.CacheKeysRequest, {}),
    (requests.CacheKeysRequest, {'cache_keys': 'k'}),
    (requests.GuildRequest, {}),
    (requests.GuildRequest, {'guild_id': None}),
    (requests.GuildRequest, {'guild_id': 'x'}),
    (requests.RecordPlayRequest, {'guild_id': 1, 'duration_seconds': 3, 'cache_hit': 'maybe'}),
    (requests.GuildNameRequest, {'guild_id': 1}),
    (requests.AddItemsRequest, {'playlist_id': 1, 'items': [{'title': 'no url'}], 'max_size': 5}),
    (requests.AddItemsRequest, {'playlist_id': 1, 'items': 'text', 'max_size': 5}),
    (requests.RecordHistoryItemRequest, {'playlist_id': 1, 'item': {}, 'max_size': 5}),
])
def test_a_missing_or_malformed_body_is_refused(model, body):
    '''Each is a 422 on the server: the request never reached the database.'''
    with pytest.raises(ValidationError):
        model.model_validate(body)


@pytest.mark.parametrize('model, body', [
    (requests.PlaylistRequest, {'playlist_id': 1}),
    (requests.RenamePlaylistRequest, {'playlist_id': 1, 'name': 'n'}),
    (requests.AddItemsRequest, {'playlist_id': 1, 'items': [], 'max_size': 5}),
    (requests.DeleteItemRequest, {'item_id': 1}),
    (requests.DeleteItemByIndexRequest, {'playlist_id': 1, 'index': 0}),
    (requests.RecordHistoryItemRequest, {'playlist_id': 1, 'item': {'video_url': 'u', 'title': 't'}, 'max_size': 5}),
])
def test_a_row_id_request_names_the_guild_of_the_row(model, body):
    '''A sharded db finds the shard by guild, which a row id cannot say, so the request without one is refused.'''
    with pytest.raises(ValidationError):
        model.model_validate(body)
    assert model.model_validate({**body, 'guild_id': 7}).guild_id == 7
    with pytest.raises(ValidationError):
        model.model_validate({**body, 'guild_id': 'x'})
    with pytest.raises(ValidationError):
        model.model_validate({**body, 'guild_id': None})


def test_the_v3_models_are_the_current_ones_with_the_guild_optional():
    '''/v3 answers the ten row-id routes as it did before `guild_id` was required: every other field is unchanged.'''
    assert set(requests.REQUESTS_V3) == {('playlist', name) for name in db_routes.PLAYLIST_V3.routes}
    for key, old in requests.REQUESTS_V3.items():
        current = requests.REQUESTS[key]
        assert issubclass(old, current) and old is not current
        assert set(old.model_fields) == set(current.model_fields)
        assert not old.model_fields['guild_id'].is_required()
        assert current.model_fields['guild_id'].is_required()
        assert {name: field.annotation for name, field in old.model_fields.items() if name != 'guild_id'} == {
            name: field.annotation for name, field in current.model_fields.items() if name != 'guild_id'}


def test_a_v3_request_may_leave_the_guild_out():
    '''The one thing that differs: the body /v3 accepted without a guild is still accepted there.'''
    assert requests.PlaylistRequestV3(playlist_id=1).guild_id is None
    assert requests.DeleteItemRequestV3.model_validate({'item_id': 1, 'guild_id': None}).guild_id is None
    assert requests.AddItemsRequestV3(playlist_id=1, items=[], max_size=5).guild_id is None
