'''
Fail a pod's telemetry run for a metric, span or logger its manifest documents and no test ever emitted.

The otel-contract plugin fails a run for telemetry that is emitted and not documented, and only warns about the
reverse, because a manifest may rightly describe something a test cannot reach. But a warning nobody reads is how a
documented signal stops being checked: ``pod_lifecycle_phase`` fell out of the dispatcher's manifest when the
updater dropped it as unobserved, and the page and the checks quietly agreed it was never there. So a whole signal
that is documented and not observed fails here, unless it is listed below with the reason.

Only whole signals fail. A span attribute or log field documented but not seen (``retry_count`` on a request that
never retried) is a case a span legitimately has no value for, and listing every such pair would be noise.

The plugin keeps its report in a module-private session object, and otel-contract is pinned exactly in
pyproject.toml, so reading it is as stable as the pin; ``tests/ci/test_telemetry_strict.py`` fails if the shape
moves.
'''
import re
from pathlib import Path

import pytest
from otel_contract import plugin as otel_contract_plugin

#: A warning about a whole signal, as otel_contract.contract.check words it. An attribute or field is
#: "span 'x': 'attr' documented but not observed", which this does not match.
UNOBSERVED_SIGNAL = re.compile(r"^(metric|span|logger) '[^']+': documented but not observed$")

#: Signals a pod's tests cannot (yet) emit, by the pod whose manifest documents them. Each is a gap to close, not a
#: pattern to copy: delete the entry when a test emits the signal.
KNOWN_UNOBSERVED = {
    # main_loop's lifecycle test walks the phases, but the gauge is not read while it does.
    'discord_dispatcher': {"metric 'pod_lifecycle_phase': documented but not observed"},
    'discord_gateway': {"metric 'pod_lifecycle_phase': documented but not observed"},
}


def unobserved_signals(warnings, manifest: str) -> list:
    '''
    The warnings that fail a run: a whole signal documented and not observed, and not a known gap.

    ``manifest`` is the path the run was given; the pod is the directory it sits in.
    '''
    allowed = KNOWN_UNOBSERVED.get(Path(manifest).parent.name, set())
    return [warning for warning in warnings if UNOBSERVED_SIGNAL.match(warning) and warning not in allowed]


def unobserved(config) -> list:
    '''The failing signals of a run the otel-contract plugin judged; none when it did not, or for ``--telemetry-update``.'''
    report = otel_contract_plugin._SESSION.report  # pylint: disable=protected-access
    manifest = config.getoption('telemetry_manifest', default=None)
    if not report.done or not manifest or config.getoption('telemetry_update', default=False):
        return []
    return unobserved_signals(report.warnings, manifest)


@pytest.hookimpl(trylast=True)
def pytest_sessionfinish(session):
    '''A pod's telemetry run also fails for a whole signal its manifest documents and no test emitted.'''
    if unobserved(session.config) and session.exitstatus == pytest.ExitCode.OK:
        session.exitstatus = pytest.ExitCode.TESTS_FAILED


def pytest_terminal_summary(terminalreporter, config):
    '''Say which signals, after the plugin's own contract section.'''
    for warning in unobserved(config):
        terminalreporter.write_line(f'FAIL: {warning}: emit it in a test, or drop it from the manifest', red=True)
