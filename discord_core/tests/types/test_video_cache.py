'''Tests for the cache config model shared by the music cog, the broker and the db pod.'''
import pytest
from pydantic import ValidationError

from discord_core.types.video_cache import MusicCacheConfig


def test_music_cache_config_defaults():
    '''An empty section gives the defaults, so a raw dict never yields None limits'''
    config = MusicCacheConfig()
    assert config.enable_cache_files is False
    assert config.max_cache_files == 2048
    assert config.max_cache_size_mb is None


def test_music_cache_config_rejects_non_positive_limits():
    '''A zero file or size limit would evict everything, so it is refused at load'''
    with pytest.raises(ValidationError):
        MusicCacheConfig(max_cache_files=0)
    with pytest.raises(ValidationError):
        MusicCacheConfig(max_cache_size_mb=0)
