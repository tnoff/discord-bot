'''The dispatch client as the db pod runs it: the markov loops fetch history and emojis through it.

The client lives in core and the dispatcher serves it, but the db pod is the one that calls it, so the
spans it emits belong to this pod's telemetry. The dispatcher is a stand-in that answers the three routes.
'''
import asyncio

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from discord_core.clients.http_dispatch_client import HttpDispatchClient
from discord_core.routes import dispatch as dispatch_routes
from discord_core.types.dispatch_request import FetchChannelHistoryRequest, FetchGuildEmojisRequest
from discord_core.types.dispatch_result import ChannelHistoryResult, GuildEmojisResult


def _dispatcher_app() -> web.Application:
    '''Accepts a fetch with a request id, then answers that id with an empty result.'''
    results: dict = {}

    async def fetch_history(request):
        body = await request.json()
        results['h'] = {'guild_id': body['guild_id'], 'channel_id': body['channel_id'],
                        'after_message_id': body.get('after_message_id'), 'messages': []}
        return web.json_response({'request_id': 'h'}, status=202)

    async def fetch_emojis(request):
        body = await request.json()
        results['e'] = {'guild_id': body['guild_id'], 'emojis': []}
        return web.json_response({'request_id': 'e'}, status=202)

    async def get_result(request):
        return web.json_response(results[request.match_info['request_id']])

    app = web.Application()
    app.router.add_post(dispatch_routes.FETCH_HISTORY.template, fetch_history)
    app.router.add_post(dispatch_routes.FETCH_EMOJIS.template, fetch_emojis)
    app.router.add_get(dispatch_routes.GET_RESULT.template, get_result)
    return app


@pytest.mark.asyncio
async def test_a_history_fetch_is_answered_through_the_dispatchers_routes():
    async with TestClient(TestServer(_dispatcher_app())) as test_client:
        client = HttpDispatchClient(str(test_client.make_url('')), session=test_client.session)
        queue = client.register_cog_queue('markov')
        await client.submit_request(FetchChannelHistoryRequest(cog_name='markov', guild_id=1, channel_id=2, limit=50))
        result = await asyncio.wait_for(queue.get(), timeout=5.0)
    assert isinstance(result, ChannelHistoryResult)
    assert (result.guild_id, result.channel_id, result.error) == (1, 2, None)


@pytest.mark.asyncio
async def test_an_emoji_fetch_is_answered_through_the_dispatchers_routes():
    async with TestClient(TestServer(_dispatcher_app())) as test_client:
        client = HttpDispatchClient(str(test_client.make_url('')), session=test_client.session)
        queue = client.register_cog_queue('markov')
        await client.submit_request(FetchGuildEmojisRequest(cog_name='markov', guild_id=1))
        result = await asyncio.wait_for(queue.get(), timeout=5.0)
    assert isinstance(result, GuildEmojisResult)
    assert (result.guild_id, result.error) == (1, None)
