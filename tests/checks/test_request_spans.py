'''
Every HTTP server gets its request span from the base, and no handler opens a second SERVER span.

The base opens one SERVER span per request, named by route (AiohttpServerBase.TRACE_REQUESTS), so a span
count is a request count. A handler that also opened its own SERVER span would count the request twice,
and a server that never opted in would not be counted at all: both read as a plausible number rather than
an error, so both are pinned here.
'''
import ast
import inspect
from pathlib import Path

import pytest

from discord_broker.servers.broker_server import BrokerHttpServer
from discord_commands.servers.commands_server import CommandsHttpServer
from discord_db.servers.database_server import DatabaseHttpServer
from discord_dispatcher.servers.dispatch_server import DispatchHttpServer
from discord_downloader.servers.download_server import DownloadHttpServer
from discord_search.servers.media_search_server import MediaSearchHttpServer
from discord_search.servers.youtube_music_search_server import YoutubeMusicSearchHttpServer

ROOT = Path(__file__).resolve().parents[2]
POD_SERVER_DIRS = sorted(ROOT.glob('discord_*/servers'))
SERVERS = [BrokerHttpServer, CommandsHttpServer, DatabaseHttpServer, DispatchHttpServer, DownloadHttpServer,
           MediaSearchHttpServer, YoutubeMusicSearchHttpServer]


@pytest.mark.parametrize('server', SERVERS, ids=lambda s: s.__name__)
def test_a_server_that_serves_routes_opts_in_to_the_request_span(server):
    assert server.TRACE_REQUESTS is True


def _opens_a_server_span(path: Path) -> list[int]:
    '''Line numbers of every `SpanKind.SERVER` reference in the module.'''
    return [node.lineno for node in ast.walk(ast.parse(path.read_text()))
            if isinstance(node, ast.Attribute) and node.attr == 'SERVER'
            and isinstance(node.value, ast.Name) and node.value.id == 'SpanKind']


@pytest.mark.parametrize('server_dir', [d for d in POD_SERVER_DIRS if d.parent.name != 'discord_core'],
                         ids=lambda d: d.parent.name)
def test_no_pod_handler_opens_its_own_server_span(server_dir):
    found = {f.name: _opens_a_server_span(f) for f in server_dir.glob('*.py')}
    assert not {name: lines for name, lines in found.items() if lines}, inspect.cleandoc(
        '''a handler opened a SERVER span of its own; the base already opened this request's. Set attributes
        on trace.get_current_span() instead.''')
