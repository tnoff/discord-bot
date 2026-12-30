'''
Which shard a guild belongs to, the same answer in every pod.

Discord's own function: a guild id is a snowflake, and the gateway puts a guild on shard
``(guild_id >> 22) % shard_count``. Using it for every tier means a dispatcher shard, a db shard and a gateway shard
with the same count line up (shard ``i`` of each holds the same guilds). The counts are separate settings, so a tier
can have more or fewer shards than another; nothing here ties them together.

A request that names no guild (a bot-wide item) has no shard of its own and goes to shard ``0``.
'''

# A snowflake's timestamp occupies the bits above the 22 below it; the guild's shard is taken from that part.
SNOWFLAKE_SHARD_SHIFT = 22


def shard_of(guild_id: int | None, shard_count: int) -> int:
    '''The shard, from ``0`` to ``shard_count - 1``, that serves the guild; ``0`` when there is no guild.'''
    if shard_count < 1:
        raise ValueError(f'shard_count must be at least 1, got {shard_count}')
    if not guild_id:
        return 0
    return (int(guild_id) >> SNOWFLAKE_SHARD_SHIFT) % shard_count


def check_shard_index(shard_id: int, shard_count: int) -> None:
    '''Raise ValueError unless ``shard_id`` names one of the ``shard_count`` shards.'''
    if shard_count < 1:
        raise ValueError(f'shard_count must be at least 1, got {shard_count}')
    if not 0 <= shard_id < shard_count:
        raise ValueError(f'shard_id {shard_id} is outside 0..{shard_count - 1} (shard_count {shard_count})')
