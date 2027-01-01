import pytest

from discord_core.utils.music_limits import (
    DEFAULT_MESSAGE_DELETE_AFTER, DEFAULT_QUEUE_MAX_SIZE, DEFAULT_SERVER_PLAYLIST_MAX_SIZE, MusicLimits, music_limits,
)


@pytest.mark.parametrize('settings', [None, {}, {'general': None, 'playlist': None, 'player': None}])
def test_music_limits_defaults(settings):
    '''An absent block, or blocks with nothing under them, give the shared defaults.'''
    assert music_limits(settings) == MusicLimits(
        DEFAULT_MESSAGE_DELETE_AFTER, DEFAULT_SERVER_PLAYLIST_MAX_SIZE, DEFAULT_QUEUE_MAX_SIZE)
    assert (DEFAULT_MESSAGE_DELETE_AFTER, DEFAULT_SERVER_PLAYLIST_MAX_SIZE, DEFAULT_QUEUE_MAX_SIZE) == (300, 64, 128)


def test_music_limits_reads_each_from_its_own_block():
    '''Each limit comes from its own sub-block, and a string value is an int.'''
    limits = music_limits({'general': {'message_delete_after': '10'},
                           'playlist': {'server_playlist_max_size': 5},
                           'player': {'queue_max_size': 7}})
    assert limits == MusicLimits(message_delete_after=10, server_playlist_max_size=5, queue_max_size=7)
