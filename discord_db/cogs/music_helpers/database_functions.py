"""
Session-taking helpers for the `video_cache` catalog.

What is left of what used to be every database function in the music cog. The
markov, playlist and guild-analytics groups have crossed the seam into
`clients/`, and their helpers went with them -- these are the last functions
that take an open `AsyncSession` as their first argument.

They stay for now because `VideoCacheClient` calls them and it lives in the
broker, not the bot: `cache_cleanup` interleaves the catalog row, the Redis
checkout registry and the S3 object in one loop, so the orchestration cannot
follow the rows across without dragging the broker's Redis registry into the
persistence tier. See interfaces/database_protocols.VideoCacheStore.
"""
from sqlalchemy import select, asc, update, delete, exists
from sqlalchemy.sql.functions import count as sql_count
from sqlalchemy.ext.asyncio import AsyncSession

from discord_db.database import VideoCache, VideoCacheGuild, VideoCacheLink

async def list_video_cache_where_delete_ready(db_session: AsyncSession):
    """List cache files ready for processing"""
    return (await db_session.execute(
        select(VideoCache).where(VideoCache.ready_for_deletion == True)  # noqa: E712
    )).scalars().all()

async def get_video_cache_by_url(db_session: AsyncSession, webpage_url: str):
    """Get video cache by url"""
    return (await db_session.execute(
        select(VideoCache).where(VideoCache.video_url == webpage_url)
    )).scalars().first()

async def delete_video_cache(db_session: AsyncSession, video_cache_id: int):
    """Remove video cache with guild associations"""
    item = await db_session.get(VideoCache, video_cache_id)
    if not item:
        return False
    # SQLite does not enforce ON DELETE CASCADE, so the links go explicitly
    await db_session.execute(delete(VideoCacheGuild).where(VideoCacheGuild.video_cache_id == video_cache_id))
    await db_session.delete(item)
    await db_session.commit()
    return True


async def delete_video_cache_by_path(db_session: AsyncSession, base_path: str):
    """Remove the video cache rows whose object key is base_path. Returns how many."""
    items = (await db_session.execute(select(VideoCache).where(VideoCache.base_path == base_path))).scalars().all()
    for item in items:
        await db_session.execute(delete(VideoCacheGuild).where(VideoCacheGuild.video_cache_id == item.id))
        await db_session.delete(item)
    await db_session.commit()
    return len(items)


async def count_video_cache(db_session: AsyncSession):
    """Get video cache count"""
    return (await db_session.execute(
        select(sql_count()).select_from(VideoCache)
    )).scalar()


async def touch_video_cache_guild(db_session: AsyncSession, video_cache_id: int, guild_id: int, now):
    """Record that a guild used a cached video: create its link, or bump the existing one. Does not commit."""
    link = (await db_session.execute(
        select(VideoCacheGuild).where(VideoCacheGuild.video_cache_id == video_cache_id,
                                      VideoCacheGuild.guild_id == guild_id)
    )).scalars().first()
    if link:
        link.count = (link.count or 0) + 1
        link.last_iterated_at = now
        return
    db_session.add(VideoCacheGuild(video_cache_id=video_cache_id, guild_id=guild_id, count=1,
                                   created_at=now, last_iterated_at=now))


async def list_video_cache_guild_ids(db_session: AsyncSession):
    """Every guild that holds at least one link"""
    return list((await db_session.execute(select(VideoCacheGuild.guild_id).distinct())).scalars().all())


async def video_cache_evict_guild(db_session: AsyncSession, guild_id: int, max_files: int, max_size_bytes: int | None):
    '''Drop one guild's oldest links until it is within max_files and, if set, max_size_bytes.

    Only this guild's links are looked at, so another guild's usage cannot push this one's entries out
    and the reverse. Rows already flagged for deletion do not count: they are on their way out for
    everyone. Returns the ids of the video_cache rows whose link was dropped; the caller flags those
    left with no link at all.
    '''
    rows = (await db_session.execute(
        select(VideoCacheGuild, VideoCache.file_size_bytes)
        .join(VideoCache, VideoCache.id == VideoCacheGuild.video_cache_id)
        .where(VideoCacheGuild.guild_id == guild_id, VideoCache.ready_for_deletion == False)  # noqa: E712
        .order_by(asc(VideoCacheGuild.last_iterated_at), asc(VideoCacheGuild.id))
    )).all()
    total_bytes = sum(size or 0 for _, size in rows)
    remaining = len(rows)
    dropped = []
    for link, size in rows:
        over_count = remaining > max_files
        over_size = max_size_bytes is not None and total_bytes > max_size_bytes
        if not over_count and not over_size:
            break
        dropped.append(link.video_cache_id)
        await db_session.delete(link)
        remaining -= 1
        total_bytes -= size or 0
    await db_session.commit()
    return dropped


async def video_cache_mark_unlinked(db_session: AsyncSession, video_cache_ids: list[int]):
    """Flag, from the given rows, the ones no guild links to any more. Returns how many were flagged."""
    if not video_cache_ids:
        return 0
    result = await db_session.execute(
        update(VideoCache)
        .where(VideoCache.id.in_(video_cache_ids),
               ~exists().where(VideoCacheGuild.video_cache_id == VideoCache.id))
        .values(ready_for_deletion=True)
    )
    await db_session.commit()
    return result.rowcount


async def video_cache_mark_legacy_deletion(db_session: AsyncSession, max_files: int, max_size_bytes: int | None):
    '''Apply the old global limits to rows no guild has a link to.

    Those are rows cataloged before per-guild links existed. A guild adopts one by using it (its link
    is made on the next use), and the rest age out here, oldest first, rather than the whole cache
    being flagged the moment the links arrive. Returns how many were flagged.
    '''
    rows = (await db_session.execute(
        select(VideoCache)
        .where(VideoCache.ready_for_deletion == False,  # noqa: E712
               ~exists().where(VideoCacheGuild.video_cache_id == VideoCache.id))
        .order_by(asc(VideoCache.last_iterated_at))
    )).scalars().all()
    total_bytes = sum(row.file_size_bytes or 0 for row in rows)
    remaining = len(rows)
    flagged = 0
    for row in rows:
        if remaining <= max_files and (max_size_bytes is None or total_bytes <= max_size_bytes):
            break
        row.ready_for_deletion = True
        flagged += 1
        remaining -= 1
        total_bytes -= row.file_size_bytes or 0
    await db_session.commit()
    return flagged


async def video_cache_mark_all_deletion(db_session: AsyncSession):
    """Mark every item for deletion, regardless of the count or size limits"""
    await db_session.execute(update(VideoCache).values(ready_for_deletion=True))
    await db_session.commit()


async def touch_cache_link(db_session: AsyncSession, guild_id: int, cache_key: str, size_bytes: int | None, now):
    """Record that a guild used a cached object: create its link, or bump the one it has. Commits."""
    link = (await db_session.execute(
        select(VideoCacheLink).where(VideoCacheLink.guild_id == guild_id, VideoCacheLink.cache_key == cache_key)
    )).scalars().first()
    if link:
        link.count = (link.count or 0) + 1
        link.last_iterated_at = now
        if size_bytes is not None:
            link.size_bytes = size_bytes
    else:
        db_session.add(VideoCacheLink(guild_id=guild_id, cache_key=cache_key, size_bytes=size_bytes, count=1,
                                      created_at=now, last_iterated_at=now))
    await db_session.commit()


async def list_cache_link_guild_ids(db_session: AsyncSession):
    """Every guild that holds at least one cache link"""
    return list((await db_session.execute(select(VideoCacheLink.guild_id).distinct())).scalars().all())


async def evict_cache_links_guild(db_session: AsyncSession, guild_id: int, max_files: int, max_size_bytes: int | None):
    '''Drop one guild's oldest links until it is within max_files and, if set, max_size_bytes.

    Only this guild's links are looked at, so another guild's usage cannot push this one's entries out and the
    reverse. Returns the keys dropped. The objects are not touched: the caller deletes one once no shard links it.
    '''
    links = (await db_session.execute(
        select(VideoCacheLink).where(VideoCacheLink.guild_id == guild_id)
        .order_by(asc(VideoCacheLink.last_iterated_at), asc(VideoCacheLink.id))
    )).scalars().all()
    total_bytes = sum(link.size_bytes or 0 for link in links)
    remaining = len(links)
    dropped = []
    for link in links:
        if remaining <= max_files and (max_size_bytes is None or total_bytes <= max_size_bytes):
            break
        dropped.append(link.cache_key)
        await db_session.delete(link)
        remaining -= 1
        total_bytes -= link.size_bytes or 0
    await db_session.commit()
    return dropped


async def drop_all_cache_links(db_session: AsyncSession):
    """Drop every link and return the distinct keys they named"""
    keys = list((await db_session.execute(select(VideoCacheLink.cache_key).distinct())).scalars().all())
    await db_session.execute(delete(VideoCacheLink))
    await db_session.commit()
    return keys


async def linked_cache_keys(db_session: AsyncSession, cache_keys: list[str]):
    """The given keys that at least one link names"""
    if not cache_keys:
        return []
    return list((await db_session.execute(
        select(VideoCacheLink.cache_key).where(VideoCacheLink.cache_key.in_(cache_keys)).distinct()
    )).scalars().all())


async def remove_cache_links(db_session: AsyncSession, cache_keys: list[str]):
    """Drop every link to the given keys. Returns how many were dropped."""
    if not cache_keys:
        return 0
    result = await db_session.execute(delete(VideoCacheLink).where(VideoCacheLink.cache_key.in_(cache_keys)))
    await db_session.commit()
    return result.rowcount
