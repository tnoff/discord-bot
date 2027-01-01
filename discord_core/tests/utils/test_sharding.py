'''Tests for shard_of and check_shard_index.'''
import pytest
from pydantic import ValidationError

from discord_core.utils.common import GeneralConfig
from discord_core.utils.sharding import check_shard_index, shard_of

# A snowflake whose shard under count N is n % N: the part above the low 22 bits is what counts.
def snowflake(n: int) -> int:
    '''A guild id whose ``id >> 22`` is ``n``.'''
    return (n << 22) | 12345


def test_shard_of_is_discords_function():
    '''The guild id's bits above the low 22, modulo the count.'''
    assert [shard_of(snowflake(n), 4) for n in range(8)] == [0, 1, 2, 3, 0, 1, 2, 3]


def test_shard_of_one_shard_is_always_zero():
    '''With one shard every guild is in it, which is how an unsharded deployment behaves.'''
    assert {shard_of(snowflake(n), 1) for n in range(50)} == {0}


def test_shard_of_without_a_guild_is_zero():
    '''An item that names no guild goes to shard 0.'''
    assert shard_of(None, 3) == 0
    assert shard_of(0, 3) == 0


def test_shard_of_a_real_guild_id():
    '''A guild id from Discord's documentation shifts down to its timestamp part first.'''
    assert shard_of(41771983423143937, 2) == (41771983423143937 >> 22) % 2


def test_shard_of_refuses_a_count_below_one():
    '''No shards is a configuration mistake, not a guild at shard 0.'''
    with pytest.raises(ValueError, match='at least 1'):
        shard_of(snowflake(1), 0)


def test_check_shard_index_accepts_every_shard_and_nothing_else():
    '''Shards run from 0 to count - 1.'''
    for shard in range(3):
        check_shard_index(shard, 3)
    for shard in (-1, 3):
        with pytest.raises(ValueError, match='outside'):
            check_shard_index(shard, 3)
    with pytest.raises(ValueError, match='at least 1'):
        check_shard_index(0, 0)


def test_general_config_defaults_to_one_shard():
    '''Nothing changes for a config that does not mention sharding.'''
    config = GeneralConfig()
    assert (config.dispatch_shard_id, config.dispatch_shard_count) == (0, 1)


def test_general_config_refuses_a_shard_outside_the_count():
    '''A pod told it is shard 2 of 2 would serve nothing: the config is refused at startup.'''
    assert GeneralConfig(dispatch_shard_id=1, dispatch_shard_count=2).dispatch_shard_id == 1
    with pytest.raises(ValidationError):
        GeneralConfig(dispatch_shard_id=2, dispatch_shard_count=2)
    with pytest.raises(ValidationError):
        GeneralConfig(dispatch_shard_count=0)


def test_general_config_refuses_a_database_shard_outside_the_count():
    '''The db pod's shard is checked the way the dispatcher's is, and defaults to the one shard there is today.'''
    config = GeneralConfig()
    assert (config.database_shard_id, config.database_shard_count) == (0, 1)
    assert GeneralConfig(database_shard_id=1, database_shard_count=2).database_shard_id == 1
    with pytest.raises(ValidationError, match='database_shard_id 2'):
        GeneralConfig(database_shard_id=2, database_shard_count=2)
    with pytest.raises(ValidationError):
        GeneralConfig(database_shard_count=0)
