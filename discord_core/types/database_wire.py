'''
Wire envelope for the persistence-tier HTTP surface.

One response model for every route on the db pod: a result, or an error, never
both -- and **both over HTTP 200**. That is the media_search error-envelope
lesson applied to a second seam, and here it is also the answer to "which layer
owns retrying".

`HttpClientMixin._http` calls `raise_for_status()` inside
`async_retry_broker_command`, so any non-2xx loses its body, and a 5xx, a timeout or
a refused connection is retried three times with 1, 2 and 4 second backoff. A 4xx is
not retried (the wrapper re-raises it at once, since it will not change), but the
caller still never sees the typed body that came with it. Two things follow:

  A "no such row" encoded as 404 would fail the call instead of returning the typed
  body that said so, and the caller could not tell "missing" from "the pod is
  broken".

  A database fault encoded as 5xx would be retried by the client on top of the
  three retries the pod already ran against its own engine -- nine attempts and
  up to ~30 seconds of wall clock for one `get_playlist`, which is exactly the
  compounding the spec's open question was about.

So non-2xx stays reserved for the pod itself being broken or absent -- a
connection error, or a genuine 500 out of aiohttp -- which is the one failure
class the client is nearest to and the only one worth a client-side ladder. A
route that wants a typed answer to a request the pod will not serve (a guild that
belongs to another shard) has to put it in the envelope too, or the client raises
without it.

`result` is deliberately untyped here. Thirty-odd routes returning thirty-odd
shapes would mean thirty-odd response models whose only job is to name a field;
the client validates the payload into the DTO its Protocol method already
promised, and that DTO is the contract.
'''
from typing import Any

from pydantic import BaseModel

from discord_core.exceptions import DatabaseUnavailable, WrongDatabaseShard


class DatabaseErrorBody(BaseModel):
    '''A persistence-tier failure, flattened for the wire.'''
    detail: str
    #: True when the pod is healthy and refused the request because the guild belongs to another shard.
    wrong_shard: bool = False

    @classmethod
    def from_exception(cls, error: Exception) -> 'DatabaseErrorBody':
        '''
        Flatten whatever the store raised into a reportable detail string.

        The exception type is deliberately not carried across. The caller cannot
        do anything different for an OperationalError than for a
        PendingRollbackError -- both mean the pod tried and could not -- and
        naming SQLAlchemy's exception hierarchy on the wire would make the bot
        need SQLAlchemy to read the response, which is what this seam exists to
        stop.

        error : The exception the store raised after its own retries
        '''
        return cls(detail=f'{error.__class__.__name__}: {error}')

    @classmethod
    def for_wrong_shard(cls, guild_id: int, shard_index: int, shard_count: int) -> 'DatabaseErrorBody':
        '''The answer to a request for a guild this pod's shard does not hold.'''
        return cls(detail=f'guild {guild_id} does not belong to database shard {shard_index} of {shard_count}',
                   wrong_shard=True)

    def to_exception(self) -> DatabaseUnavailable | WrongDatabaseShard:
        '''Rebuild the exception the caller sees on the bot side.'''
        if self.wrong_shard:
            return WrongDatabaseShard(self.detail)
        return DatabaseUnavailable(self.detail)


class DatabaseResponse(BaseModel):
    '''
    Result of one store call: a result, or an error, never both.

    `result` is None for both "the method returns None" and "the method returned
    nothing" because those are the same thing -- every Protocol method that can
    answer "no such row" already does it by returning None, so there is nothing
    for the envelope to disambiguate.
    '''
    result: Any = None
    error: DatabaseErrorBody | None = None
