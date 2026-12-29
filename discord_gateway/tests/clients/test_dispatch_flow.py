'''
A cog's reply, sent over the real dispatcher client.

The cog tests hand a cog a stand-in dispatcher, so the CLIENT span the gateway makes to the dispatcher pod
(`POST /v1/dispatch/send`) never happened in any test and the manifest, which is collected from them, did not list it.
This runs one send through the real client against a stub peer (testing/fakes/stub_peer.py) and asserts the route it
reached, so the manifest records what prod emits and a send that stops reaching the dispatcher fails here.
'''
import pytest

from discord_core.clients.http_dispatch_client import HttpDispatchClient
from discord_core.routes import dispatch as dispatch_routes

from discord_gateway.cogs.common import CogHelperBase

from testing.fakes.stub_peer import StubPeer
from testing.helpers import fake_context  #pylint:disable=unused-import


@pytest.mark.asyncio
async def test_a_cogs_reply_is_sent_through_the_dispatcher_pod(fake_context):  #pylint:disable=redefined-outer-name
    '''`dispatch_message` accepts the reply at once and the client delivers it to the dispatcher pod.'''
    async with StubPeer(dispatch_routes.ALL) as dispatcher:
        dispatch_client = HttpDispatchClient(dispatcher.url)
        cog = CogHelperBase(fake_context['bot'], {}, dispatch_client)
        assert await cog.dispatch_message(fake_context['guild'].id, fake_context['channel'].id, 'hello') == 'hello'
        await dispatch_client.close()
    assert dispatcher.calls == [dispatch_routes.SEND]
