'''Tests for the `!play` input wire types and the broker bundle bodies added for #1356.'''
import pytest
from pydantic import ValidationError

from discord_core.types.broker_bundles import BundleInputFailureRequest, SetBundleTotalRequest
from discord_core.cogs.music_helpers.common import SearchType
from discord_core.types.media_request import MediaRequest
from discord_core.types.playlist_add_request import PlaylistAddRequest, parse_media_request
from discord_core.types.search import SearchResult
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
                                     'bundle_uuid'])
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


def _track(**overrides) -> MediaRequest:
    fields = {'guild_id': 1, 'channel_id': 2, 'requester_name': 'someone', 'requester_id': 3,
              'search_result': SearchResult(search_type=SearchType.YOUTUBE, raw_search_string='https://yt/x'),
              'added_from_history': True, 'history_playlist_item_id': 9}
    fields.update(overrides)
    return MediaRequest(**fields)


def test_search_input_takes_a_search_or_tracks_but_not_both_or_neither():
    '''An input is one source; two would not say which to expand, none would queue nothing.'''
    with pytest.raises(ValidationError, match='exactly one'):
        _input(search=None)
    with pytest.raises(ValidationError, match='exactly one'):
        _input(tracks=[_track()])
    assert _input(search=None, tracks=[_track()]).search is None


def test_search_input_tracks_must_not_be_empty():
    '''An empty list is the caller's job to answer ("contains no items"), not the search pod's.'''
    with pytest.raises(ValidationError, match='must not be empty'):
        _input(search=None, tracks=[])


def test_search_input_add_to_playlist_only_goes_with_a_search():
    '''Tracks that are already expanded have nothing to add to a playlist.'''
    assert _input(add_to_playlist=4).add_to_playlist == 4
    with pytest.raises(ValidationError, match='only applies to a search'):
        _input(search=None, tracks=[_track()], add_to_playlist=4)


def test_search_input_tracks_keep_their_uuid_and_history_fields_through_json():
    '''Each track's uuid and history ids are fixed by the caller and must survive the hop, so a
    redelivered item is the same track. A PlaylistAddRequest keeps its subclass.'''
    plain = _track()
    adding = PlaylistAddRequest(guild_id=1, channel_id=2, requester_name='someone', requester_id=3,
                                search_result=SearchResult(search_type=SearchType.DIRECT,
                                                           raw_search_string='https://x/y'), playlist_id=5)
    sent = _input(search=None, tracks=[plain, adding])
    back = SearchInputRequest.model_validate(sent.model_dump(mode='json'))
    assert [t.uuid for t in back.tracks] == [plain.uuid, adding.uuid]
    assert back.tracks[0].added_from_history is True
    assert back.tracks[0].history_playlist_item_id == 9
    assert isinstance(back.tracks[1], PlaylistAddRequest) and back.tracks[1].playlist_id == 5


def test_a_requests_trace_parent_is_unset_until_stamped_and_survives_the_wire():
    '''The track's own trace root rides the request across pods, separate from the command's span_context.'''
    assert _track().trace_parent is None
    stamped = _track(span_context={'trace_id': 1, 'span_id': 2, 'trace_flags': 1},
                     trace_parent={'trace_id': 3, 'span_id': 4, 'trace_flags': 1})
    again = parse_media_request(stamped.model_dump(mode='json'))
    assert again.trace_parent == {'trace_id': 3, 'span_id': 4, 'trace_flags': 1}
    assert again.span_context == {'trace_id': 1, 'span_id': 2, 'trace_flags': 1}
