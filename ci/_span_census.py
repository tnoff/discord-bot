'''
Measures every `otel_span_wrapper(...)` / `async_otel_span_wrapper(...)` call
site in the tree via static AST resolution (`_otel_resolve.py`), and renders
the call sites whose name is only known at run time into
docs/monitoring/trace_linking.md.

**What it no longer does.** It used to render the dispatcher's span table too.
Each pod's spans, with kind and attributes, now come from the otel-contract
manifests (`<pod>/telemetry.yaml`, docs/monitoring/telemetry.md), which are
checked against what the pod's tests emit. What a manifest cannot say is which
call sites are named at run time, so those stay here.

**What "exempt" means here.** A handful of span names are built from a
runtime value this repo has no way to know without executing the function --
a route name passed as a parameter, a Discord command's own qualified name
resolved from `ctx` inside `@command_wrapper`. These are reported, not
dropped: `measure()` always returns the exempt list alongside the resolved
one, and `render_trace_linking_doc()` renders the exempt list into the doc.
'''
import ast
from dataclasses import dataclass
from pathlib import Path

from ci._doc_blocks import exempt_table, replace_block
from ci._otel_resolve import CallSiteVisitor, Corpus, pod_of, unparse
from ci._roots import SERVICE_ROOTS, CORE_ROOT

REPO_ROOT = Path(__file__).resolve().parents[1]
TRACE_LINKING_DOC = REPO_ROOT / 'docs' / 'monitoring' / 'trace_linking.md'

_WRAPPER_NAMES = ('otel_span_wrapper', 'async_otel_span_wrapper')
#: `HttpClientMixin.op_span(name, attributes)`: a client operation's span, always CLIENT (it takes no kind).
_METHOD_NAMES = ('op_span',)
_DEFAULT_KIND = 'INTERNAL'  # the wrapper functions' own default

#: Package root -> the short pod label the hand-written docs already use.
_POD_LABELS = {root: name for name, root in SERVICE_ROOTS.items()}
_POD_LABELS[CORE_ROOT] = 'core (shared)'

_BEGIN_EXEMPT = (
    '<!-- BEGIN GENERATED(exempt-span-appendix) by tests/checks/test_span_census.py. '
    'Do not edit this block by hand.\n     '
    'Regenerate with: UPDATE_SPAN_CENSUS=1 pytest tests/checks/test_span_census.py -->'
)
_END_EXEMPT = '<!-- END GENERATED(exempt-span-appendix) -->'


@dataclass(frozen=True)
class SpanEntry:
    '''One statically-resolved span name, fully attributed.'''
    name: str
    kind: str
    pod: str
    source: str  # 'relative/path.py:123'


@dataclass(frozen=True)
class ExemptSpan:
    '''One call site this census could not resolve, with why.'''
    source: str
    reason: str
    expression: str


class _SpanVisitor(CallSiteVisitor):
    '''Finds every span-wrapper call.'''
    call_names = tuple(_WRAPPER_NAMES)
    method_call_names = _METHOD_NAMES


def _kind_of(call: ast.Call) -> str | None:
    '''`kind=SpanKind.X` or `kind=trace.SpanKind.X` -> `'X'`; omitted -> the
    wrapper's own INTERNAL default; any other shape -> unresolvable (None).
    '''
    if isinstance(call.func, ast.Attribute) and call.func.attr in _METHOD_NAMES:
        return 'CLIENT'
    kw = next((k.value for k in call.keywords if k.arg == 'kind'), None)
    if kw is None:
        return _DEFAULT_KIND
    if isinstance(kw, ast.Attribute):
        return kw.attr
    return None


def _name_expr(call: ast.Call):
    if call.args:
        return call.args[0]
    return next((k.value for k in call.keywords if k.arg == 'span_name'), None)


def measure(corpus: Corpus | None = None) -> tuple[list, list]:
    '''Every span-wrapper call site in the tree, resolved where possible.

    Returns `(resolved, exempt)` -- `resolved` is a `SpanEntry` per
    statically-determined span name (more than one per call site when a
    subclass fan-out applies), `exempt` is an `ExemptSpan` per call site
    that could not be resolved, in both cases covering the WHOLE tree, not
    just the dispatcher.
    '''
    corpus = corpus or Corpus()
    resolved: list[SpanEntry] = []
    exempt: list[ExemptSpan] = []
    for path, tree in corpus.trees.items():
        visitor = _SpanVisitor()
        visitor.visit(tree)
        for call, cls in visitor.hits:
            source = f'{path.relative_to(corpus.repo_root)}:{call.lineno}'
            name_expr = _name_expr(call)
            if name_expr is None:
                exempt.append(ExemptSpan(source, 'no resolvable name argument',
                                         unparse(call)))
                continue
            kind = _kind_of(call)
            if kind is None:
                exempt.append(ExemptSpan(source, 'unresolvable kind= argument',
                                         unparse(call)))
                continue
            results = corpus.resolve(name_expr, file=path, cls=cls)
            if not results:
                exempt.append(ExemptSpan(source, 'span name not statically determinable',
                                         unparse(name_expr)))
                continue
            for r in results:
                # `r.file` is the FAN-OUT attribution (the subclass that
                # supplies the override) and drives `pod` alone -- `source`
                # always points at the call site itself (`path:call.lineno`),
                # which is constant across every fanned-out row from this one
                # call and is where a reader would actually look.
                pod_root = pod_of(r.file, corpus.repo_root)
                resolved.append(SpanEntry(
                    name=r.value, kind=kind,
                    pod=_POD_LABELS.get(pod_root, pod_root),
                    source=source,
                ))
    return resolved, exempt


def _exempt_appendix(exempt: list) -> str:
    rows = sorted({(e.source, e.reason, e.expression) for e in exempt})
    lines = [
        'Every `otel_span_wrapper`/`async_otel_span_wrapper` call site this',
        "census can't reduce to a literal string, repo-wide -- not just the",
        'dispatcher. Each one is a genuine runtime value (a route name passed',
        'as a parameter, a Discord command name resolved from `ctx`), not a',
        'gap in the resolver: see `ci/_otel_resolve.py` for exactly',
        'which constructs it does and does not follow.',
        '',
        *exempt_table(rows),
    ]
    return '\n'.join(lines)


def render_trace_linking_doc(original: str, exempt: list) -> str:
    '''Replace the generated block in `original`, leaving everything
    else -- the hand-written narrative -- untouched.
    '''
    return replace_block(original, _BEGIN_EXEMPT, _END_EXEMPT, _exempt_appendix(exempt),
                         'trace_linking.md')
