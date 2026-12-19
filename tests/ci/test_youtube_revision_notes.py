'''
The page parsing and rendering are pure and stated directly; `main` reads the tracked file from a real
throwaway git repo, the way `test_package_versions.py` does, with the history given as a file.
'''
import pytest

from ci import _youtube_revision_notes as notes
from ci._scratch_repo import commit, git, init_scratch_repo

HISTORY = '''This page lists YouTube Data API changes and documentation updates.

### December 15, 2026

Updated the [Branding Guidelines](https://developers.google.com/youtube/terms/branding-guidelines.md.txt).

### November 16, 2026

- Co-views count. See [`videos`](https://developers.google.com/youtube/data/reference/rest/v3/videos.md.txt).

### November 3, 2026

Thumbnails for Shorts.
'''


def test_parse_entries_gives_iso_dates_in_page_order():
    entries = notes.parse_entries(HISTORY)
    assert [date for date, _ in entries] == ['2026-12-15', '2026-11-16', '2026-11-03']
    assert entries[0][1].startswith('### December 15, 2026')
    assert 'November 16' not in entries[0][1]


def test_parse_entries_without_headings_is_empty():
    assert not notes.parse_entries('no headings here')


def test_parse_entries_rejects_an_impossible_date():
    with pytest.raises(ValueError):
        notes.parse_entries('### February 31, 2026\n\ntext')


@pytest.mark.parametrize('old, new, expected', [
    ('2026-11-16', '2026-12-15', ['2026-12-15']),
    ('2026-11-03', '2026-12-15', ['2026-12-15', '2026-11-16']),
    ('2026-11-03', '2026-11-16', ['2026-11-16']),
    ('2026-12-15', '2026-12-15', []),
    ('2026-12-16', '2027-01-01', []),
])
def test_entries_between_excludes_old_and_includes_new(old, new, expected):
    assert [date for date, _ in notes.entries_between(HISTORY, old, new)] == expected


def test_render_marks_demotes_headings_and_rewrites_links():
    body = notes.render(notes.entries_between(HISTORY, '2026-11-03', '2026-12-15'), '2026-11-03', '2026-12-15')
    assert body.startswith(notes.MARKER)
    assert '2 entries' in body
    assert '#### December 15, 2026' in body
    assert '#### November 16, 2026' in body
    assert '.md.txt' not in body
    assert 'branding-guidelines)' in body


def test_render_singular():
    body = notes.render(notes.entries_between(HISTORY, '2026-11-16', '2026-12-15'), '2026-11-16', '2026-12-15')
    assert '1 entry' in body


def test_render_says_so_when_nothing_matched():
    body = notes.render([], '2026-12-15', '2026-12-20')
    assert body.startswith(notes.MARKER)
    assert 'check it by hand' in body


def test_render_truncates_an_oversized_body(monkeypatch):
    monkeypatch.setattr(notes, 'MAX_BODY_CHARS', 50)
    body = notes.render([('2026-12-15', '### December 15, 2026\n\n' + 'x' * 500)], '2026-11-16', '2026-12-15')
    assert 'Truncated' in body
    assert 'x' * 100 not in body


def _repo_with_dates(tmp_path, monkeypatch, old, new):
    init_scratch_repo(tmp_path, monkeypatch)
    (tmp_path / '.github').mkdir()
    revision = tmp_path / notes.REVISION_FILE
    revision.write_text(f'{old}\n')
    commit(tmp_path, 'base')
    git(tmp_path, 'branch', 'base')
    revision.write_text(f'{new}\n')
    (tmp_path / 'other').write_text(new)  # a commit even when the date did not move
    commit(tmp_path, 'bump')
    history = tmp_path / 'history.md'
    history.write_text(HISTORY)
    return str(history)


def test_main_prints_the_entries_between_the_two_dates(tmp_path, monkeypatch, capsys):
    history = _repo_with_dates(tmp_path, monkeypatch, '2026-11-16', '2026-12-15')
    assert notes.main(['--base', 'base', '--source', history]) == 0
    out = capsys.readouterr().out
    assert '#### December 15, 2026' in out
    assert 'November 16' not in out.split('\n', 3)[3]


def test_main_is_quiet_when_the_date_did_not_move(tmp_path, monkeypatch, capsys):
    history = _repo_with_dates(tmp_path, monkeypatch, '2026-12-15', '2026-12-15')
    assert notes.main(['--base', 'base', '--source', history]) == 0
    captured = capsys.readouterr()
    assert not captured.out
    assert 'unchanged' in captured.err


def test_main_fetches_when_no_source_is_given(tmp_path, monkeypatch, capsys):
    _repo_with_dates(tmp_path, monkeypatch, '2026-11-16', '2026-12-15')
    monkeypatch.setattr(notes, 'fetch_history', lambda: HISTORY)
    assert notes.main(['--base', 'base']) == 0
    assert 'December 15' in capsys.readouterr().out


def test_read_date_fails_on_a_missing_file(tmp_path, monkeypatch):
    init_scratch_repo(tmp_path, monkeypatch)
    (tmp_path / 'other').write_text('x')
    commit(tmp_path, 'base')
    with pytest.raises(SystemExit, match='does not exist'):
        notes.read_date('HEAD')


def test_read_date_fails_without_a_date(tmp_path, monkeypatch):
    init_scratch_repo(tmp_path, monkeypatch)
    (tmp_path / '.github').mkdir()
    (tmp_path / notes.REVISION_FILE).write_text('not a date\n')
    commit(tmp_path, 'base')
    with pytest.raises(SystemExit, match='no YYYY-MM-DD'):
        notes.read_date('HEAD')


def test_fetch_history_refuses_plain_http():
    with pytest.raises(ValueError, match='non-https'):
        notes.fetch_history('http://example.com/x')


def test_fetch_history_reads_the_response(monkeypatch):
    class Response:
        '''Context-manager stand-in for the urlopen result.'''
        def __enter__(self):
            return self
        def __exit__(self, *exc):
            return False
        def read(self):
            return b'### December 15, 2026\n'
    seen = {}
    def fake_urlopen(url, timeout):
        seen['url'], seen['timeout'] = url, timeout
        return Response()
    monkeypatch.setattr(notes.urllib.request, 'urlopen', fake_urlopen)
    assert notes.fetch_history() == '### December 15, 2026\n'
    assert seen == {'url': notes.HISTORY_URL, 'timeout': notes.FETCH_TIMEOUT}
