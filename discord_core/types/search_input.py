'''
Wire types for handing a `!play` input to the search pod (#1356).

The commands pod used to expand the input itself and queue every track in a loop that held its guild's
FIFO slot. It now does only the short part (join voice, create the bundle) and posts one SearchInputRequest;
the search pod expands it and queues each track as its own claimable item, so a pod cut off mid-command no
longer strands a half-queued playlist.

`request_id` is the idempotency key. It is chosen by the caller, once, so a retried POST, a redelivered
queue item and a second expansion of the same input all name the same work and can be told apart from a
new `!play`. The track items the search pod derives from it are plain MediaRequests, each with a uuid
assigned at expansion, so no queue item needs a type of its own here.

Lives in types/ rather than next to either pod so the commands pod can build one and the search pod read
it without importing each other.
'''
from pydantic import BaseModel, Field, model_validator

from discord_core.types.playlist_add_request import AnyMediaRequest


class SearchInputRequest(BaseModel):
    '''
    One input for the search pod to queue: a search to expand, or tracks that are already expanded.

    Exactly one of `search` and `tracks`. `playlist queue` and `random play` read a playlist's items
    from the db pod themselves, so what they hand over is a list of tracks and the expand stage is
    skipped; the track items are written straight from it. Each track carries the uuid, the
    requester and, for history, `added_from_history` and `history_playlist_item_id`, all assigned
    once by the caller, so a redelivery never has to rebuild them.
    '''
    request_id: str = Field(description='Idempotency key chosen by the caller; the same id is the same input')
    guild_id: int = Field(description='Guild the command was issued in')
    channel_id: int = Field(description='Text channel the command was issued in; replies go here')
    requester_id: int = Field(description='User who issued the command')
    requester_name: str = Field(description='How the requester is shown in the guild')
    bundle_uuid: str = Field(description='The bundle the commands pod already created for this input')
    search: str | None = Field(
        default=None, description='What the user typed after the command: a search, a URL or a playlist')
    add_to_playlist: int | None = Field(
        default=None, description='With `search`: add what it finds to this playlist instead of playing it')
    tracks: list[AnyMediaRequest] | None = Field(
        default=None, description='Already-expanded tracks to queue as they are; the expand stage is skipped')
    span_context: dict | None = Field(
        default=None, description='Serialised span context of the command, so the track traces link back to it')

    @model_validator(mode='after')
    def _one_source(self) -> 'SearchInputRequest':
        '''An input is a search or a track list, never both and never neither.'''
        if (self.search is None) == (self.tracks is None):
            raise ValueError('exactly one of search and tracks is required')
        if self.tracks is not None and not self.tracks:
            raise ValueError('tracks must not be empty')
        if self.tracks is not None and self.add_to_playlist is not None:
            raise ValueError('add_to_playlist only applies to a search')
        return self


class SearchInputResponse(BaseModel):
    '''202 once the input is stored; nothing is lost after this, whichever pod dies next.'''
    request_id: str = Field(description='Echo of the request id')
    duplicate: bool = Field(default=False, description='True when this request id had already been accepted')
