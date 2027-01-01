'''
Per-pod configuration reference, rendered from each pod's own CLI entrypoint
docstring and spliced into that pod's page, ``docs/pods/<pod>.md``, between one
pair of markers under its ``## Configuration`` heading.

Four of the six pods' entrypoints (``discord_db/cli/database.py``,
``discord_broker/cli/broker.py``, ``discord_downloader/cli/downloader.py``,
``discord_search/cli/search.py``) already carry an accurate "Configure with:"
docstring block naming every config key that pod's ``run()`` reads, required
vs. optional, with real defaults. The other two (``discord_gateway/cli/bot.py``,
``discord_dispatcher/cli/dispatcher.py``) grew the same block once this
generator existed to read it. None of that prose is worth retyping into a doc
by hand a second time -- this module reads it straight off the module AST and
splices it in verbatim, so the doc cannot drift from the docstring the way a
hand-copied one has drifted before (see project_docs_ci_scope_decisions and
every other generator in this package).

**No hardcoded pod -> entrypoint-module map.** ``ci._roots.SERVICE_ROOTS``
gives pod name -> package root (``'bot': 'discord_gateway'``); combined with
``ci._image_deps.declared_scripts()``, which reads every package's own
``pyproject.toml`` live, the entrypoint module for a root is whichever console
script's target lives under it. A root with no declared script, or a docstring
that lost its "Configure with:" marker, fails the generator loudly rather than
silently emitting an empty section for that pod.

**Static, not measured by import** -- unlike ``_image_deps``/``_seam_topology``,
which run each entrypoint in a subprocess to see what it actually reaches. A
docstring is text sitting in the file; `ast.parse` + `ast.get_docstring` reads
it the same way `_otel_resolve.py` and `_span_census.py` statically resolve
source rather than importing it, and it is the whole module docstring in this
case, not an expression inside a function.
'''
import ast
from pathlib import Path

from ci._doc_blocks import replace_block
from ci._image_deps import IMAGE_NAMES, REPO_ROOT, declared_scripts
from ci._roots import SERVICE_ROOTS

#: Spelled out one literal path each, not built from a directory and the pod name: the tests' own guard
#: (tests/ci/test_skippable_changes.py) reads `REPO_ROOT / 'docs' / 'pods' / <f-string>` as a read of the
#: whole directory, which would stop a prose edit to any pod page from skipping the tests. test_pod_docs_cover_the_pods
#: keeps this in step with SERVICE_ROOTS.
POD_DOCS = {
    'broker': REPO_ROOT / 'docs' / 'pods' / 'broker.md',
    'commands': REPO_ROOT / 'docs' / 'pods' / 'commands.md',
    'db': REPO_ROOT / 'docs' / 'pods' / 'db.md',
    'dispatcher': REPO_ROOT / 'docs' / 'pods' / 'dispatcher.md',
    'downloader': REPO_ROOT / 'docs' / 'pods' / 'downloader.md',
    'gateway': REPO_ROOT / 'docs' / 'pods' / 'gateway.md',
    'search': REPO_ROOT / 'docs' / 'pods' / 'search.md',
}

_BEGIN = (
    '<!-- BEGIN GENERATED(config-reference) by tests/checks/test_config_reference.py. '
    'Do not edit this block by hand.\n     '
    'Regenerate with: UPDATE_CONFIG_REFERENCE=1 pytest tests/checks/test_config_reference.py -->'
)
_END = '<!-- END GENERATED(config-reference) -->'

_MARKER = 'Configure with:'

#: Pod short names in the order IMAGE_NAMES already declares them -- the same
#: order the CI matrix and docs/architecture.md's edge table walk the six pods
#: in. Derived rather than restated: a reordering of IMAGE_NAMES carries this
#: along with it instead of leaving two orderings to keep in step by hand.
POD_ORDER = [name.replace('discord-', '') for name in IMAGE_NAMES.values()]


def entrypoint_module(root: str) -> str:
    '''The dotted module path whose console script lives under `root`.

    Reads every package's own pyproject.toml via `declared_scripts()` rather
    than assuming `root.cli.<root-without-prefix>` -- the one console script
    each package declares is the actual, checked-in contract; a module that
    merely sits in `cli/` but is not wired to a script would be the wrong thing
    to document here.
    '''
    for target in declared_scripts().values():
        module, _, _func = target.partition(':')
        if module.split('.')[0] == root:
            return module
    raise AssertionError(
        f'No console script in any pyproject.toml targets a module under {root!r}. '
        'Every SERVICE_ROOTS entry must have one -- add [project.scripts] to '
        f'{root}/pyproject.toml.'
    )


def configure_with_block(module: str) -> str:
    '''The verbatim "Configure with:" block from `module`'s module docstring.

    `clean=False` so the block's own internal indentation and alignment --
    the whole reason it is legible -- survives the trip through `ast`
    unchanged, rather than being dedented by `inspect.cleandoc`.
    '''
    path = REPO_ROOT / Path(*module.split('.')).with_suffix('.py')
    tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
    doc = ast.get_docstring(tree, clean=False)
    if doc is None or _MARKER not in doc:
        raise AssertionError(
            f'{path} has no "Configure with:" block in its module docstring. '
            'Add one (see discord_db/cli/database.py for the shape) before '
            'regenerating the pod pages.'
        )
    return doc[doc.index(_MARKER):].rstrip('\n')


def pod_doc_path(pod: str) -> Path:
    '''The page that carries `pod`'s generated block: docs/pods/<pod>.md.'''
    return POD_DOCS[pod]


def render_block(pod: str) -> str:
    '''Render `pod`'s config reference from a live read of its own entrypoint
    docstring.

    No heading and no GENERATED markers of its own -- this is the BODY spliced
    between the paired markers already sitting in the pod's page, by
    `render_pod_doc`, the same shape as `_seam_topology.render_block`.
    '''
    block = configure_with_block(entrypoint_module(SERVICE_ROOTS[pod]))
    return '\n'.join(['```', block, '```'])


def render_pod_doc(pod: str, original: str) -> str:
    '''Splice `pod`'s generated config block into `original` (the full current
    content of its page), following the same paired-marker pattern as
    `_seam_topology.render_architecture_doc`. Everything outside the markers --
    the hand-written text around it -- passes through untouched.
    '''
    return replace_block(original, _BEGIN, _END, render_block(pod), f'pods/{pod}.md')
