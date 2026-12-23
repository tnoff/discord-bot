'''A pod's telemetry run fails for a whole signal its manifest documents and no test emits (testing/telemetry_strict.py).'''
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from otel_contract import plugin

from testing import telemetry_strict
from testing.telemetry_strict import KNOWN_UNOBSERVED, unobserved_signals

ROOT = Path(__file__).resolve().parents[2]
MANIFESTS = sorted(ROOT.glob('discord_*/telemetry.yaml'))


def test_a_whole_signal_documented_and_not_observed_fails():
    '''A metric, a span and a logger each; the wording is the plugin's, so these are what it prints.'''
    warnings = ["metric 'queue_depth': documented but not observed",
                "span 'message_dispatcher.send': documented but not observed",
                "logger 'main': documented but not observed"]
    assert unobserved_signals(warnings, 'discord_search/telemetry.yaml') == warnings


def test_an_attribute_or_field_documented_and_not_observed_does_not():
    '''A span with no value for ``retry_count`` on a request that never retried is not a missing signal.'''
    warnings = ["span 'POST /v1/dispatch/send': 'retry_count' documented but not observed",
                "logger 'main': 'exc' documented but not observed",
                "metric 'queue_depth': 'queue' documented but not observed",
                'no telemetry observed at all: is the code emitting under a provider?']
    assert not unobserved_signals(warnings, 'discord_search/telemetry.yaml')


def test_a_known_gap_passes_for_its_own_manifest_only():
    '''The list is per manifest: the same gap in another pod is a new one.'''
    warning = "metric 'pod_lifecycle_phase': documented but not observed"
    assert not unobserved_signals([warning], 'discord_dispatcher/telemetry.yaml')
    assert unobserved_signals([warning], 'discord_search/telemetry.yaml') == [warning]


@pytest.mark.parametrize('pod', sorted(KNOWN_UNOBSERVED))
def test_every_known_gap_names_a_pod_whose_manifest_documents_the_signal(pod):
    '''A gap kept after its manifest or signal went would excuse nothing and hide that it was closed.'''
    documented = yaml.safe_load((ROOT / pod / 'telemetry.yaml').read_text(encoding='utf-8'))
    for warning in KNOWN_UNOBSERVED[pod]:
        kind, name = warning.split(' ')[0], warning.split("'")[1]
        assert name in documented[{'metric': 'metrics', 'span': 'spans', 'logger': 'logs'}[kind]], warning


def test_the_plugin_still_keeps_its_report_where_the_conftest_reads_it():
    '''conftest.py reads the report from the plugin's session object; a release that moved it fails here, not silently.'''
    report = plugin._SESSION.report  # pylint: disable=protected-access
    assert hasattr(report, 'done') and hasattr(report, 'warnings')


@pytest.mark.parametrize('manifest', MANIFESTS, ids=lambda path: path.parent.name)
def test_every_pod_documents_its_lifecycle_phase(manifest):
    '''Every pod runs under run_pod, which publishes it. The updater drops a signal no test emitted, and with the
    gap allowed above, nothing else would notice this one go.'''
    documented = yaml.safe_load(manifest.read_text(encoding='utf-8'))
    assert 'pod_lifecycle_phase' in documented['metrics'], f'{manifest.relative_to(ROOT)} lost pod_lifecycle_phase'


# --- the hooks, driven with a stand-in for the plugin's report and for pytest's config and session -----------------

GAP = "metric 'queue_depth': documented but not observed"


class _Config:
    def __init__(self, manifest='discord_search/telemetry.yaml', update=False):
        self._options = {'telemetry_manifest': manifest, 'telemetry_update': update}

    def getoption(self, name, default=None):
        return self._options.get(name, default)


def _judged(monkeypatch, warnings, done=True):
    monkeypatch.setattr(plugin._SESSION, 'report', SimpleNamespace(done=done, warnings=warnings))  # pylint: disable=protected-access


def test_a_run_the_plugin_judged_fails_when_a_signal_is_unobserved(monkeypatch):
    _judged(monkeypatch, [GAP])
    session = SimpleNamespace(config=_Config(), exitstatus=pytest.ExitCode.OK)
    telemetry_strict.pytest_sessionfinish(session)
    assert session.exitstatus == pytest.ExitCode.TESTS_FAILED


def test_a_run_that_already_failed_keeps_its_own_status(monkeypatch):
    _judged(monkeypatch, [GAP])
    session = SimpleNamespace(config=_Config(), exitstatus=pytest.ExitCode.INTERRUPTED)
    telemetry_strict.pytest_sessionfinish(session)
    assert session.exitstatus == pytest.ExitCode.INTERRUPTED


@pytest.mark.parametrize('config, done', [(_Config(), False), (_Config(manifest=None), True),
                                          (_Config(update=True), True)])
def test_a_run_with_the_plugin_off_or_no_manifest_or_updating_is_left_alone(monkeypatch, config, done):
    _judged(monkeypatch, [GAP], done=done)
    session = SimpleNamespace(config=config, exitstatus=pytest.ExitCode.OK)
    telemetry_strict.pytest_sessionfinish(session)
    assert session.exitstatus == pytest.ExitCode.OK


def test_the_summary_names_each_unobserved_signal(monkeypatch):
    _judged(monkeypatch, [GAP, "span 'x': 'attr' documented but not observed"])
    lines = []
    reporter = SimpleNamespace(write_line=lambda line, **_: lines.append(line))
    telemetry_strict.pytest_terminal_summary(reporter, _Config())
    assert lines == [f'FAIL: {GAP}: emit it in a test, or drop it from the manifest']
