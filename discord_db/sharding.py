'''
What a db pod does to belong to one shard of a sharded db (#1431).

Each pod holds the guilds whose ``shard_of(guild, database_shard_count)`` is its ``database_shard_id`` and refuses
the rest (``DatabaseHttpServer``'s guard). This is the other half: a pod must not start on data that is not its own,
and two shards must not write their backups to the same key.
'''
from sqlalchemy import select

from discord_core.exceptions import DiscordBotException
from discord_core.utils.sharding import shard_of

from discord_db.database import Guild

# How many foreign guild ids the refusal names: enough to recognise the database, not a page of ids.
FOREIGN_GUILDS_SHOWN = 5


def backup_key_prefix(shard_index: int, shard_count: int) -> str:
    '''What each of a sharded db's backup keys starts with, so two shards sharing a bucket never write one key.

    Empty for an unsharded db: its keys stay exactly what they were.
    '''
    if shard_count <= 1:
        return ''
    return f'shard-{shard_index}-of-{shard_count}-'


async def refuse_foreign_guilds(session_generator, shard_index: int, shard_count: int) -> None:
    '''Raise unless every guild this database knows belongs to this shard.

    A shard started from a copy of the whole unsharded database would serve its own guilds correctly and carry the
    rest as dead weight, and the markov loop would go on reading the rest. Refusing at start is the cheap way to
    say so: the cutover gives each shard its own database (or removes the other shards' guilds first).
    '''
    if shard_count <= 1:
        return
    async with session_generator() as session:
        server_ids = (await session.execute(select(Guild.server_id))).scalars().all()
    foreign = sorted(guild_id for guild_id in server_ids
                     if guild_id is not None and shard_of(guild_id, shard_count) != shard_index)
    if foreign:
        shown = ', '.join(str(guild_id) for guild_id in foreign[:FOREIGN_GUILDS_SHOWN])
        raise DiscordBotException(
            f'database shard {shard_index} of {shard_count} holds {len(foreign)} guild(s) that belong to other '
            f'shards (for example {shown}): it was not started from a database of its own')
