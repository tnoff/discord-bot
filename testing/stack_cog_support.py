'''Build a Music cog over the in-process broker, download and search code, for the tests that need what they do.'''
from unittest.mock import MagicMock

from discord_gateway.cogs.music import Music

from testing.fakes.in_process_stack import attach_in_process_broker, attach_in_process_download, attach_in_process_search


def prepared_cog(mocker, fake_context, config, *, download=False, search=False):
    """A Music cog on the in-process broker (and, if asked, download and search), with no sleeping."""
    cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
    attach_in_process_broker(cog)
    if download:
        attach_in_process_download(cog)
    if search:
        attach_in_process_search(cog)
    cog.dispatcher = MagicMock()
    mocker.patch('discord_gateway.cogs.music.sleep', return_value=True)
    return cog
