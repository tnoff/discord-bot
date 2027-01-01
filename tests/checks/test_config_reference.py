'''
The per-pod "Configure with:" reference spliced into each pod's docs/pods/<pod>.md,
and the assertions that keep it honest.

Generated straight from each pod's own `cli/<entrypoint>.py` module docstring
via `ast`, rather than a second hand-maintained copy -- this project's
documented reason every other `ci/_*.py` generator exists (see
_seam_topology.py, _span_census.py).
'''
import os

import pytest

import ci._config_reference as config_reference
from ci._config_reference import (
    POD_DOCS, POD_ORDER, configure_with_block, entrypoint_module, pod_doc_path, render_pod_doc,
)
from ci._image_deps import IMAGE_NAMES
from ci._roots import SERVICE_ROOTS


def test_pod_order_covers_exactly_the_six_pods():
    '''POD_ORDER, derived from IMAGE_NAMES, must name every SERVICE_ROOTS pod once.

    Pinned so a pod added to one table without the other fails here instead of
    the generated doc quietly carrying five sections forever.
    '''
    assert set(POD_ORDER) == set(SERVICE_ROOTS)
    assert len(POD_ORDER) == len(set(POD_ORDER))


def test_pod_docs_cover_the_pods():
    '''Every pod has its page in POD_DOCS, and the page exists.'''
    assert set(POD_DOCS) == set(SERVICE_ROOTS)
    for pod, path in POD_DOCS.items():
        assert path.name == f'{pod}.md' and path.is_file()


def test_every_pod_resolves_to_an_entrypoint_module():
    '''Every SERVICE_ROOTS package declares exactly the one console script this
    generator expects to find under it.
    '''
    for pod, root in SERVICE_ROOTS.items():
        module = entrypoint_module(root)
        assert module in IMAGE_NAMES, (
            f'{pod}: entrypoint_module resolved {module!r}, which IMAGE_NAMES '
            'does not recognise as one of the six image entrypoints.'
        )


def test_every_entrypoint_has_a_configure_with_block():
    '''Every one of the six entrypoints' docstrings carries the marker.

    Guards the failure mode the task that added this generator called out by
    name: a pod whose docstring loses the block should fail loudly here, not
    silently render an empty section in the pod's page.
    '''
    for module in IMAGE_NAMES:
        block = configure_with_block(module)
        assert block.startswith('Configure with:')
        assert len(block.splitlines()) > 1


def test_configure_with_block_missing_marker_raises(tmp_path, monkeypatch):
    '''A module with no "Configure with:" marker in its docstring fails loudly.'''
    monkeypatch.setattr(config_reference, 'REPO_ROOT', tmp_path)
    package = tmp_path / 'no_marker_pod' / 'cli'
    package.mkdir(parents=True)
    (tmp_path / 'no_marker_pod' / '__init__.py').write_text('', encoding='utf-8')
    (package / '__init__.py').write_text('', encoding='utf-8')
    (package / 'entry.py').write_text("'''No marker here.'''\n", encoding='utf-8')

    with pytest.raises(AssertionError, match='Configure with'):
        config_reference.configure_with_block('no_marker_pod.cli.entry')


def test_entrypoint_module_missing_script_raises():
    '''A root with no declared console script fails loudly rather than
    silently resolving to nothing.
    '''
    with pytest.raises(AssertionError, match='No console script'):
        entrypoint_module('not_a_real_package')


@pytest.mark.parametrize('pod', POD_ORDER)
def test_config_reference_doc_is_current(pod):
    '''The generated block in docs/pods/<pod>.md matches a live read of that
    pod's own entrypoint docstring.

    Regenerate with: UPDATE_CONFIG_REFERENCE=1 pytest tests/checks/test_config_reference.py
    '''
    path = pod_doc_path(pod)
    original = path.read_text(encoding='utf-8')
    rendered = render_pod_doc(pod, original)
    if os.environ.get('UPDATE_CONFIG_REFERENCE'):
        path.write_text(rendered, encoding='utf-8')
        original = rendered
    assert original == rendered, (
        f'docs/pods/{pod}.md\'s config reference is out of date. Regenerate with:\n'
        '    UPDATE_CONFIG_REFERENCE=1 pytest tests/checks/test_config_reference.py'
    )
