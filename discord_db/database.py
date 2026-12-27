from datetime import datetime, timezone

from sqlalchemy.orm import declarative_base
from sqlalchemy import BigInteger, Column, DateTime, Integer, String, Boolean
from sqlalchemy.types import TypeDecorator
from sqlalchemy import ForeignKey, Index, UniqueConstraint

BASE = declarative_base()


class UTCDateTime(TypeDecorator):  # pylint: disable=abstract-method
    '''Timezone-aware DateTime that reads back as UTC on every backend.

    Postgres' timestamptz hands back aware datetimes. SQLite has no such type:
    SQLAlchemy stores the wall-clock text and returns a *naive* datetime, which
    then fails to compare against an aware one and serializes without an offset
    over the db pod's HTTP API. Normalizing to UTC on the way in and re-attaching
    it on the way out makes the two behave the same. The DDL is unchanged --
    this renders as the plain DateTime(timezone=True) it wraps.
    '''
    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value, dialect):
        if value is not None and value.tzinfo is not None:
            return value.astimezone(timezone.utc)
        return value

    def process_result_value(self, value, dialect):
        if value is not None and value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value

#
# Markov Tables
#

class MarkovChannel(BASE):
    '''
    Markov channel
    '''
    __tablename__ = 'markov_channel'
    __table_args__ = (
        UniqueConstraint('channel_id', 'server_id',
                         name='_unique_markov_channel'),
    )
    id = Column(Integer, primary_key=True)
    channel_id = Column(BigInteger)
    server_id = Column(BigInteger)
    last_message_id = Column(BigInteger)

class MarkovRelation(BASE):
    '''
    Markov Relation
    '''
    __tablename__ = 'markov_relation'
    id = Column(Integer, primary_key=True)
    channel_id = Column(Integer, ForeignKey('markov_channel.id'))  # FK to markov_channel.id (int32)
    leader_word = Column(String(255))
    follower_word = Column(String(255))
    created_at = Column(UTCDateTime())

#
# Music Tables
#

def utcnow() -> datetime:
    '''
    Current UTC time, used as the insert-time default for created_at columns.

    A callable, not a value: SQLAlchemy evaluates `default=` once per INSERT.
    Passing `datetime.now(timezone.utc)` directly would freeze the import-time
    clock into every row for the life of the process.
    '''
    return datetime.now(timezone.utc)


class Playlist(BASE):
    '''
    Playlist
    '''
    __tablename__ = 'playlist'
    __table_args__ = (
        UniqueConstraint('name', 'server_id',
                         name='_server_playlist'),
    )
    id = Column(Integer, primary_key=True)
    name = Column(String(256))
    server_id = Column(BigInteger)
    last_queued = Column(UTCDateTime(), nullable=True)
    # Defaulted at the model rather than at each construction site: nothing that
    # built a Playlist ever passed it, so every row in the table has a NULL here
    # and every `ORDER BY created_at` over them is unordered.
    created_at = Column(UTCDateTime(), default=utcnow)
    is_history = Column(Boolean)


class PlaylistItem(BASE):
    '''
    Playlist Item
    '''
    __tablename__ = 'playlist_item'
    __table_args__ = (
        UniqueConstraint('video_url', 'playlist_id',
                         name='_unique_playlist_video'),
    )
    id = Column(Integer, primary_key=True)
    title = Column(String(256))
    video_url = Column(String(256))
    uploader = Column(String(256))
    playlist_id = Column(Integer, ForeignKey('playlist.id'))
    # Same as Playlist.created_at, and it matters more here: the history
    # playlist's eviction deletes "the oldest" items by this column.
    created_at = Column(UTCDateTime(), default=utcnow)


class VideoCache(BASE):
    '''
    Cached downloaded videos
    '''
    __tablename__ = 'video_cache'
    id = Column(Integer, primary_key=True)
    # YTDLP Keys
    video_id = Column(String(32))
    video_url = Column(String(256))
    title = Column(String(1024))
    uploader = Column(String(1024))
    duration = Column(Integer) # In seconds
    extractor = Column(String(256))
    # Other metadata
    last_iterated_at = Column(UTCDateTime())
    created_at = Column(UTCDateTime())
    count = Column(Integer)
    ready_for_deletion = Column(Boolean)
    file_size_bytes = Column(Integer, nullable=True)
    # File paths
    base_path = Column(String(2048))
    storage_type = Column(String(16), nullable=True)  # 's3' or 'local'


class VideoCacheGuild(BASE):
    '''
    One guild's use of a cached video.

    The object and its `video_cache` row are shared: a video is stored once, whoever asked for it.
    This link is what each guild is charged for. Eviction runs per guild over its own links, so a
    busy guild only pushes out its own entries; the shared row is flagged for deletion once the
    last guild's link to it is gone.
    '''
    __tablename__ = 'video_cache_guild'
    __table_args__ = (UniqueConstraint('video_cache_id', 'guild_id', name='uq_video_cache_guild'),)
    id = Column(Integer, primary_key=True)
    video_cache_id = Column(Integer, ForeignKey('video_cache.id', ondelete='CASCADE'), nullable=False, index=True)
    guild_id = Column(BigInteger, nullable=False, index=True)
    count = Column(Integer, default=0)
    created_at = Column(UTCDateTime())
    last_iterated_at = Column(UTCDateTime())


class VideoCacheLink(BASE):
    '''
    One guild's use of one cached object, named by the object's key (#1571).

    Replaces `video_cache` plus `video_cache_guild` once the broker has moved over: the object is found by
    its own name in the bucket, so there is no shared catalog row to join to, and a shard that owns a guild
    holds everything it needs to charge that guild. The key is the audio object's; its manifest sits beside it.
    '''
    __tablename__ = 'video_cache_link'
    __table_args__ = (UniqueConstraint('guild_id', 'cache_key', name='uq_video_cache_link'),)
    id = Column(Integer, primary_key=True)
    guild_id = Column(BigInteger, nullable=False, index=True)
    cache_key = Column(String(1024), nullable=False, index=True)
    size_bytes = Column(BigInteger, nullable=True)
    count = Column(Integer, default=0)
    created_at = Column(UTCDateTime())
    last_iterated_at = Column(UTCDateTime())


class Guild(BASE):
    '''
    Discord Guild
    '''
    __tablename__ = 'guild'
    # One row per Discord guild. Two first touches that raced used to create two, and the totals then
    # split across them; the index is what turns the loser into an IntegrityError to recover from.
    __table_args__ = (Index('uq_guild_server_id', 'server_id', unique=True),)
    id = Column(Integer, primary_key=True)
    server_id = Column(BigInteger)

class GuildVideoAnalytics(BASE):
    '''
    Analytic Data of played videos
    '''
    __tablename__ = 'server_video_analytics'
    __table_args__ = (Index('uq_server_video_analytics_guild_id', 'guild_id', unique=True),)
    id = Column(Integer, primary_key=True)
    guild_id = Column(Integer, ForeignKey('guild.id'))
    total_plays = Column(Integer, default=0)
    cached_plays = Column(Integer, default=0)
    total_duration_days = Column(Integer, default=0)
    total_duration_seconds = Column(Integer, default=0)
    created_at = Column(UTCDateTime())
    updated_at = Column(UTCDateTime())


#
# Loop lease
#

class LoopLease(BASE):
    '''
    A named, expiring claim a replica takes before running one scan of a background loop.

    Efficiency, not correctness: it stops every db replica fetching the same history each
    interval. The row is read and written in short statements, so no connection is held for
    the scan.
    '''
    __tablename__ = 'loop_lease'
    name = Column(String(64), primary_key=True)
    holder = Column(String(64), nullable=False)
    expires_at = Column(UTCDateTime(), nullable=False)
