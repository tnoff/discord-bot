'''Build a Music cog over mock clients, the way the cog tests that do not need a real broker start.

The tests that do (what the broker's queue does when a player claims, resumes or stops) build theirs with
`testing/stack_cog_support.py` and live in tests/integration/gateway_to_broker/.
'''
from unittest.mock import AsyncMock, MagicMock

from discord_gateway.cogs.music import Music

from testing.fakes.stub_cog_clients import attach_stub_broker, attach_stub_download, attach_stub_search


def prepared_cog(mocker, fake_context, config, *, download=False, search=False):
    """A Music cog on a mock broker (and, if asked, mock download and search clients), with no sleeping."""
    cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
    attach_stub_broker(cog)
    if download:
        attach_stub_download(cog)
    if search:
        attach_stub_search(cog)
    cog.dispatcher = MagicMock()
    mocker.patch('discord_gateway.cogs.music.sleep', return_value=True)
    return cog


def forwarding_cog(fake_context, config):
    """A Music cog whose commands client is a mock, to check what a stub forwards."""
    cog = Music(fake_context['bot'], config, fake_context['dispatcher'])
    attach_stub_broker(cog)
    cog.commands_client = AsyncMock()
    return cog
