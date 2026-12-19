'''
Say what Google changed in the YouTube Data API between two revision dates.

`.github/youtube-api-revision.txt` holds the date of the newest entry in Google's revision history, and
Renovate raises a PR when that date moves (see the youtube-api-revisions datasource in renovate.json). The
datasource cannot carry release notes, so the PR says only "2026-11-16 -> 2026-12-15". This prints the entries
in between as Markdown, for the `youtube-revision-notes` workflow to post as a PR comment.

    python3 -m ci._youtube_revision_notes --base origin/main

The old date is the file at `--base`, the new one the file at `--head` (default HEAD). Everything is standard
library: the workflow has no installed package. `--source` reads the history from a file instead of the network.

The page is Google's Markdown rendering, the same one Renovate scrapes, so an entry is a `### Month D, YYYY`
heading and everything up to the next one. An entry is included when old < its date <= new. The links in it
are written as `.md.txt` for machines; they are rewritten to the pages a person opens.
'''
import re
import sys
import urllib.request
from datetime import datetime

from ci._git_diff import base_head_parser, git_show

REVISION_FILE = '.github/youtube-api-revision.txt'
HISTORY_URL = 'https://developers.google.com/youtube/data/revision_history.md.txt'
HUMAN_URL = 'https://developers.google.com/youtube/data/revision_history'
#: The workflow looks for this to update its comment in place instead of adding one per push.
MARKER = '<!-- youtube-revision-notes -->'
#: GitHub rejects a comment over 65536 characters; leave room for the header and the truncation note.
MAX_BODY_CHARS = 60000
FETCH_TIMEOUT = 30

HEADING = re.compile(r'^### ([A-Z][a-z]+ \d{1,2}, \d{4})$', re.MULTILINE)
DATE_FORMAT = '%B %d, %Y'


def parse_entries(markdown: str) -> list[tuple[str, str]]:
    '''(ISO date, entry text including its heading) for every dated entry, in page order.'''
    matches = list(HEADING.finditer(markdown))
    entries = []
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index + 1 < len(matches) else len(markdown)
        # strptime raises on a heading like "February 31, 2026", which is a real format break upstream.
        date = datetime.strptime(match.group(1), DATE_FORMAT).strftime('%Y-%m-%d')
        entries.append((date, markdown[match.start():end].strip()))
    return entries


def entries_between(markdown: str, old: str, new: str) -> list[tuple[str, str]]:
    '''The entries dated after `old` up to and including `new`, newest first as the page has them.'''
    return [(date, text) for date, text in parse_entries(markdown) if old < date <= new]


def humanize_links(text: str) -> str:
    '''`.md.txt` is the machine rendering; drop it so the links open the normal page.'''
    return text.replace('.md.txt', '')


def render(entries: list[tuple[str, str]], old: str, new: str) -> str:
    '''The comment body: marker, a one-line summary and each entry.'''
    lines = [MARKER, f'### YouTube Data API changes, {old} to {new}', '']
    if not entries:
        lines.append(f'No entries in [Google\'s revision history]({HUMAN_URL}) dated after {old} up to {new}. '
                     'Renovate saw a newer date, so the page may have changed shape: check it by hand.')
        return '\n'.join(lines) + '\n'
    lines.append(f'{len(entries)} entr{"y" if len(entries) == 1 else "ies"} from [Google\'s revision history]({HUMAN_URL}). '
                 'This repo calls `playlists.list` and `playlistItems.list` only; check the entries below against those.')
    lines.append('')
    body = '\n\n'.join(humanize_links(text).replace('### ', '#### ', 1) for _, text in entries)
    if len(body) > MAX_BODY_CHARS:
        body = body[:MAX_BODY_CHARS].rstrip() + f'\n\n_Truncated, read the rest at {HUMAN_URL}._'
    lines.append(body)
    return '\n'.join(lines) + '\n'


def read_date(ref: str, path: str = REVISION_FILE) -> str:
    '''The ISO date in the tracked file at `ref`.'''
    content = git_show(ref, path)
    if content is None:
        raise SystemExit(f'{path} does not exist at {ref}')
    match = re.search(r'\d{4}-\d{2}-\d{2}', content)
    if not match:
        raise SystemExit(f'{path} at {ref} holds no YYYY-MM-DD date')
    return match.group(0)


def fetch_history(url: str = HISTORY_URL) -> str:
    '''Download the revision history page.'''
    if not url.startswith('https://'):
        raise ValueError(f'refusing a non-https history url: {url}')
    with urllib.request.urlopen(url, timeout=FETCH_TIMEOUT) as response:  # nosec B310 - https only, checked above
        return response.read().decode('utf-8')


def main(argv=None) -> int:
    '''Print the notes for the date change between --base and --head; 0 even when there are none.'''
    parser = base_head_parser('Print Google\'s YouTube Data API changelog between two tracked revision dates.')
    parser.add_argument('--source', help='read the revision history from this file instead of Google')
    args = parser.parse_args(argv)
    old, new = read_date(args.base), read_date(args.head)
    if old == new:
        print(f'revision date unchanged ({old}), nothing to say', file=sys.stderr)
        return 0
    if args.source:
        with open(args.source, encoding='utf-8') as handle:
            markdown = handle.read()
    else:
        markdown = fetch_history()
    sys.stdout.write(render(entries_between(markdown, old, new), old, new))
    return 0


if __name__ == '__main__':
    sys.exit(main())
