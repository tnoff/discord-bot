'''
Every queue a pod publishes a depth for also publishes how long its oldest item has waited.

A depth alone cannot say whether a queue is moving: a backlog of three that nothing has taken for an hour and a
backlog of three that turns over every second look the same. ``queue_oldest_wait_seconds`` is the signal that tells
them apart, and it is only worth having if it is there for every queue, since an alert or a dashboard that works on
some queues and quietly reads nothing on others is worse than neither. So a ``publish_queue_depth`` call without an
age reader fails here, wherever it is added.
'''
import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SOURCES = sorted(path for path in ROOT.glob('discord_*/**/*.py')
                 if 'tests' not in path.parts and path.name != 'queue_depth.py')


def _calls(path: Path):
    '''Every ``publish_queue_depth(...)`` call in a module.'''
    tree = ast.parse(path.read_text(encoding='utf-8'))
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            func = node.func
            name = func.id if isinstance(func, ast.Name) else getattr(func, 'attr', None)
            if name == 'publish_queue_depth':
                yield node


def _publishers():
    return [(path, call) for path in SOURCES for call in _calls(path)]


def test_the_scan_sees_the_queues():
    '''A scan that matched nothing would pass for ever, so it must find the pods' queues.'''
    assert len(_publishers()) >= 8


@pytest.mark.parametrize('path, call', _publishers(),
                         ids=lambda value: f'{value.relative_to(ROOT)}' if isinstance(value, Path)
                         else f'line{value.lineno}')
def test_every_published_queue_reports_how_long_its_oldest_item_has_waited(path, call):
    '''The third argument, or ``oldest_wait_seconds=``, is the age reader.'''
    keywords = {keyword.arg for keyword in call.keywords}
    assert len(call.args) >= 3 or 'oldest_wait_seconds' in keywords, (
        f'{path.relative_to(ROOT)}:{call.lineno} publishes a queue depth with no oldest-wait reader; give it one '
        '(see discord_core/utils/queue_depth.py: HeadAges for a queue that stores no queue time)')
