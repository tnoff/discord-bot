'''yt-dlp and its JavaScript challenge solver (yt-dlp-ejs) must be a version pair yt-dlp supports.'''
from importlib import metadata

import pytest

EJS = 'yt-dlp-ejs'


def _ejs_pin_declared_by_ytdlp() -> str | None:
    '''The exact yt-dlp-ejs version yt-dlp's own [default] extra requires, if it declares one.'''
    for requirement in metadata.requires('yt-dlp') or []:
        spec, _, marker = requirement.partition(';')
        if spec.startswith(EJS + '==') and "extra == 'default'" in marker:
            return spec.split('==', 1)[1].strip()
    return None


def test_installed_ejs_is_the_version_ytdlp_supports():
    '''
    An ejs newer or older than the one yt-dlp pins makes every YouTube download log "Challenge solver
    lib script version X is not supported" and then "n challenge solving failed".  That happened when
    yt-dlp-ejs was listed unpinned and floated to 0.9.0 against a yt-dlp that supports 0.8.0.
    '''
    pinned = _ejs_pin_declared_by_ytdlp()
    if pinned is None:
        pytest.fail('yt-dlp no longer declares a yt-dlp-ejs pin in its [default] extra; revisit how '
                    'discord_downloader/pyproject.toml chooses the ejs version')
    assert metadata.version(EJS) == pinned


def test_pin_is_read_from_the_default_extra_only(monkeypatch):
    '''Only the exact pin under the [default] extra counts; other extras and other packages do not.'''
    monkeypatch.setattr(metadata, 'requires', lambda _name: [
        'requests<3,>=2.32.2; extra == "default"',
        "yt-dlp-ejs==0.7.0; extra == 'pin'",
        "yt-dlp-ejs==0.8.0; extra == 'default'",
    ])
    assert _ejs_pin_declared_by_ytdlp() == '0.8.0'
    monkeypatch.setattr(metadata, 'requires', lambda _name: None)
    assert _ejs_pin_declared_by_ytdlp() is None


def test_a_mismatched_ejs_fails_the_check(monkeypatch):
    '''
    An installed ejs other than yt-dlp's pin is caught (0.9.0 against 0.8.0 on 2026-12-06).  The fake
    version is derived from the live pin, not hardcoded, so a later yt-dlp that pins that very version
    cannot turn this into a match.
    '''
    mismatched = f'{_ejs_pin_declared_by_ytdlp()}.post999'
    real_version = metadata.version
    monkeypatch.setattr(metadata, 'version',
                        lambda name: mismatched if name == EJS else real_version(name))
    with pytest.raises(AssertionError):
        test_installed_ejs_is_the_version_ytdlp_supports()
