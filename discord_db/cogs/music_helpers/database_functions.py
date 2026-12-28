"""
Session-taking helpers for the per-guild cache links (#1571).

The last functions that take an open `AsyncSession` as their first argument: `VideoCacheClient` calls them, and it
lives with the broker's cache orchestration rather than in the persistence tier's clients. See
interfaces/database_protocols.VideoCacheStore.
"""
from sqlalchemy import select, asc, delete
from sqlalchemy.ext.asyncio import AsyncSession

from discord_db.database import VideoCacheLink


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
