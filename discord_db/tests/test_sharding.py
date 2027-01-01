'''The db pod's shard membership: its backup key prefix, and the refusal to start on another shard's guilds.'''
from unittest.mock import AsyncMock, MagicMock

import pytest

from discord_core.exceptions import DiscordBotException

from discord_db.sharding import backup_key_prefix, refuse_foreign_guilds

# (guild_id >> 22) % 2: shard 0 and shard 1 of two.
GUILD_ON_SHARD_0 = 2 << 22
GUILD_ON_SHARD_1 = 3 << 22


def _sessions(server_ids):
    '''A session generator whose `guild` table holds these server ids.'''
    session = MagicMock()
    session.execute = AsyncMock(return_value=MagicMock(scalars=lambda: MagicMock(all=lambda: server_ids)))
    manager = MagicMock()
    manager.__aenter__ = AsyncMock(return_value=session)
    manager.__aexit__ = AsyncMock(return_value=False)
    return lambda: manager


def test_an_unsharded_db_has_no_backup_prefix_and_a_shard_has_its_own():
    assert backup_key_prefix(0, 1) == ''
    assert backup_key_prefix(1, 3) == 'shard-1-of-3-'


@pytest.mark.asyncio
async def test_an_unsharded_db_is_not_even_read():
    sessions = MagicMock()
    await refuse_foreign_guilds(sessions, 0, 1)
    sessions.assert_not_called()


@pytest.mark.asyncio
async def test_a_shard_holding_only_its_own_guilds_starts():
    await refuse_foreign_guilds(_sessions([GUILD_ON_SHARD_0, None]), 0, 2)
    await refuse_foreign_guilds(_sessions([]), 1, 2)


@pytest.mark.asyncio
async def test_a_shard_holding_another_shards_guild_refuses_to_start_and_names_some():
    with pytest.raises(DiscordBotException, match=r'shard 0 of 2 holds 2 guild\(s\).*' + str(GUILD_ON_SHARD_1)):
        await refuse_foreign_guilds(_sessions([GUILD_ON_SHARD_0, GUILD_ON_SHARD_1, GUILD_ON_SHARD_1 + 2 * (1 << 22)]),
                                    0, 2)
