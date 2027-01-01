'''
The three music limits more than one pod enforces, with one set of defaults.

The commands pod, the search pod and the broker each read ``music.player.queue_max_size``,
``music.playlist.server_playlist_max_size`` and ``music.general.message_delete_after`` out of their own config, and
the search pod's queue limit must equal the commands pod's. Each used to carry its own literal default, so a change
to one copy drifted silently. The gateway's music config model takes its defaults from here as well.
'''
from typing import NamedTuple, Optional

DEFAULT_MESSAGE_DELETE_AFTER = 300
DEFAULT_SERVER_PLAYLIST_MAX_SIZE = 64
DEFAULT_QUEUE_MAX_SIZE = 128


class MusicLimits(NamedTuple):
    '''The limits, as ints.'''
    message_delete_after: int
    server_playlist_max_size: int
    queue_max_size: int


def music_limits(music_settings: Optional[dict]) -> MusicLimits:
    '''Read the limits from a pod's ``music`` settings block (None or missing keys take the defaults).'''
    music_settings = music_settings or {}
    return MusicLimits(
        message_delete_after=int((music_settings.get('general') or {}).get(
            'message_delete_after', DEFAULT_MESSAGE_DELETE_AFTER)),
        server_playlist_max_size=int((music_settings.get('playlist') or {}).get(
            'server_playlist_max_size', DEFAULT_SERVER_PLAYLIST_MAX_SIZE)),
        queue_max_size=int((music_settings.get('player') or {}).get(
            'queue_max_size', DEFAULT_QUEUE_MAX_SIZE)),
    )
