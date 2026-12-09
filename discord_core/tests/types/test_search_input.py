'''Tests for the `!play` input wire types and the broker bundle bodies added for #1356.'''
import pytest
from pydantic import ValidationError

from discord_core.types.broker_bundles import BundleInputFailureRequest, SetBundleTotalRequest
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist_add_request import parse_media_request
from discord_core.types.search_input import SearchInputRequest, SearchInputResponse


def _input(**overrides) -> SearchInputRequest:
    fields = {'request_id': 'req-1', 'guild_id': 1, 'channel_id': 2, 'requester_id': 3,
              'requester_name': 'someone', 'search': 'lofi beats', 'bundle_uuid': 'request.bundle.x'}
    fields.update(overrides)
    return SearchInputRequest(**fields)


def test_search_input_round_trips_through_json():
    '''The commands pod dumps it and the search pod reads it back unchanged, span context included.'''
    sent = _input(span_context={'trace_id': 1, 'span_id': 2, 'trace_flags': 1})
    assert SearchInputRequest.model_validate(sent.model_dump(mode='json')) == sent


def test_search_input_span_context_is_optional():
    '''A caller with no trace context still builds a valid input.'''
    assert _input().span_context is None


@pytest.mark.parametrize('missing', ['request_id', 'guild_id', 'channel_id', 'requester_id', 'requester_name',
                                     'search', 'bundle_uuid'])
def test_search_input_requires_its_identifying_fields(missing):
    '''Without the idempotency key or the bundle the search pod could not tell inputs apart.'''
    fields = _input().model_dump()
    del fields[missing]
    with pytest.raises(ValidationError):
        SearchInputRequest(**fields)


def test_search_input_response_defaults_to_not_duplicate():
    '''A first acceptance is not a duplicate.'''
    assert SearchInputResponse(request_id='req-1').duplicate is False


def test_bundle_total_cannot_be_negative():
    '''A negative count would finalize a bundle before any track registered.'''
    assert SetBundleTotalRequest(total=0).total == 0
    with pytest.raises(ValidationError):
        SetBundleTotalRequest(total=-1)


def test_bundle_input_failure_carries_the_message():
    '''The body is the user-facing message and nothing else.'''
    assert BundleInputFailureRequest(message='nope').model_dump() == {'message': 'nope'}


def test_media_request_keeps_a_caller_set_uuid_through_the_wire():
    '''The search pod assigns each track's uuid once at expansion; it must survive a queue round trip.'''
    request = MediaRequest.model_validate({
        'uuid': 'request.fixed-by-expansion', 'guild_id': 1, 'channel_id': 2, 'requester_name': 'someone',
        'requester_id': 3, 'search_result': {'search_type': 'direct', 'raw_search_string': 'https://x/y'},
        'bundle_uuid': 'request.bundle.x'})
    assert request.uuid == 'request.fixed-by-expansion'
    again = parse_media_request(request.model_dump(mode='json'))
    assert again.uuid == 'request.fixed-by-expansion'
    assert again.bundle_uuid == 'request.bundle.x'
