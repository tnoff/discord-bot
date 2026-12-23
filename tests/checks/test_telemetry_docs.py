'''
The telemetry docs are the manifests rendered, and nothing else.

Each pod's ``telemetry.yaml`` is what its tests are checked against, and ``docs/monitoring/telemetry/<pod>.md`` is
what people read. The doc is generated from the manifest (``--telemetry-update`` writes both), so a doc that is not
the manifest rendered means one was edited by hand: a row someone added to the doc that the manifest, and so the
check, never heard of, or a manifest edit that never reached the page. Either way the page is describing something
the tests do not enforce. This fails on any such difference, and says how to put it right.
'''
from pathlib import Path

import pytest
import yaml
from otel_contract import export

ROOT = Path(__file__).resolve().parents[2]
MANIFESTS = sorted(ROOT.glob('discord_*/telemetry.yaml'))


def test_every_pod_manifest_is_found():
    '''A glob that matched nothing would pass for ever.'''
    assert len(MANIFESTS) >= 7


@pytest.mark.parametrize('manifest_path', MANIFESTS, ids=lambda path: path.parent.name)
def test_the_doc_is_the_manifest_rendered(manifest_path):
    '''The page next to the manifest's ``doc:`` key is exactly what the manifest renders to.'''
    manifest = yaml.safe_load(manifest_path.read_text(encoding='utf-8'))
    doc = (manifest_path.parent / manifest['doc']).resolve()
    assert doc.exists(), f'{manifest_path.parent.name}: the manifest names {manifest["doc"]}, which does not exist'
    assert doc.read_text(encoding='utf-8') == export.render(manifest), (
        f'{doc.relative_to(ROOT)} is not what {manifest_path.relative_to(ROOT)} renders to. The doc is generated: '
        'change the manifest and regenerate, rather than editing the doc. Regenerate with '
        f'`python -P -m pytest {manifest_path.parent.name}/tests -o addopts=--import-mode=append '
        f'--telemetry-manifest={manifest_path.relative_to(ROOT)} --telemetry-collect-each-test --telemetry-update`.')
