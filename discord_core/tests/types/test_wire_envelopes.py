'''Tests for the wire envelopes: database and queue-worker bodies.'''
import pytest
from pydantic import ValidationError

from discord_core.exceptions import DatabaseUnavailable, WrongDatabaseShard
from discord_core.types.clear_guild_result import ClearGuildResult
from discord_core.types.database_wire import DatabaseErrorBody, DatabaseResponse
from discord_core.types.queue_worker_responses import (
    BlockResponse,
    ClearGuildResponse,
    SubmitAcceptedResponse,
    SubmitRejectedResponse,
)

from testing.helpers import fake_source_dict, generate_fake_context


def test_clear_guild_result_defaults_to_no_preserved_bundles():
    '''preserved_bundle_uuids is a fresh set per instance and the result is frozen'''
    first = ClearGuildResult(dropped=[])
    second = ClearGuildResult(dropped=[])
    assert first.preserved_bundle_uuids == set()
    assert first.preserved_bundle_uuids is not second.preserved_bundle_uuids
    with pytest.raises(AttributeError):
        first.dropped = [1]


def test_clear_guild_result_carries_dropped_requests_and_bundles():
    '''The dropped requests and kept bundle uuids are exposed as given'''
    request = fake_source_dict(generate_fake_context())
    result = ClearGuildResult(dropped=[request], preserved_bundle_uuids={'b1'})
    assert result.dropped == [request]
    assert result.preserved_bundle_uuids == {'b1'}


def test_database_error_body_flattens_the_exception_class_and_message():
    '''from_exception names the class so the bot needs no SQLAlchemy to read it'''
    body = DatabaseErrorBody.from_exception(KeyError('missing'))
    assert body.detail == "KeyError: 'missing'"


def test_database_error_body_rebuilds_database_unavailable():
    '''to_exception yields the typed error with the detail preserved'''
    error = DatabaseErrorBody(detail='OperationalError: down').to_exception()
    assert isinstance(error, DatabaseUnavailable)
    assert error.detail == 'OperationalError: down'
    assert str(error) == 'database tier unavailable: OperationalError: down'


def test_a_wrong_shard_answer_rebuilds_as_wrong_database_shard_and_not_as_an_outage():
    '''A guild on another shard is a configuration error, so it must not read as DatabaseUnavailable.'''
    body = DatabaseErrorBody.for_wrong_shard(guild_id=42, shard_index=1, shard_count=3)
    assert body.wrong_shard is True
    assert 'guild 42' in body.detail and 'shard 1 of 3' in body.detail
    error = DatabaseErrorBody.model_validate(body.model_dump(mode='json')).to_exception()
    assert isinstance(error, WrongDatabaseShard)
    assert not isinstance(error, DatabaseUnavailable)


def test_an_error_body_without_the_flag_is_an_outage():
    '''A pod that predates the flag sends none; that is the old meaning.'''
    assert isinstance(DatabaseErrorBody.model_validate({'detail': 'x'}).to_exception(), DatabaseUnavailable)


def test_database_response_holds_any_result_and_defaults_to_none():
    '''result is untyped, error is optional, and the envelope round-trips'''
    assert DatabaseResponse().result is None
    assert DatabaseResponse().error is None
    ok = DatabaseResponse(result={'id': 3, 'names': ['a']})
    assert DatabaseResponse.model_validate(ok.model_dump()).result == {'id': 3, 'names': ['a']}
    failed = DatabaseResponse(error=DatabaseErrorBody(detail='x'))
    assert DatabaseResponse.model_validate_json(failed.model_dump_json()).error.detail == 'x'


def test_submit_bodies_have_fixed_status_literals():
    '''Accepted and block say ok, rejected says rejected, and wrong literals fail'''
    assert SubmitAcceptedResponse().model_dump() == {'status': 'ok'}
    assert BlockResponse().model_dump() == {'status': 'ok'}
    rejected = SubmitRejectedResponse(reason='GuildBlocked', detail='guild is blocked')
    assert rejected.model_dump() == {'status': 'rejected', 'reason': 'GuildBlocked', 'detail': 'guild is blocked'}
    with pytest.raises(ValidationError):
        SubmitAcceptedResponse(status='rejected')
    with pytest.raises(ValidationError):
        SubmitRejectedResponse(reason='x')


def test_clear_guild_response_uses_a_list_of_bundle_uuids_on_the_wire():
    '''The wire form keeps a list; a bare string is not accepted as one'''
    body = ClearGuildResponse(dropped=[{'uuid': 'u'}], preserved_bundle_uuids=['a', 'b'])
    assert body.model_dump()['preserved_bundle_uuids'] == ['a', 'b']
    with pytest.raises(ValidationError):
        ClearGuildResponse(dropped=[], preserved_bundle_uuids='abc')
