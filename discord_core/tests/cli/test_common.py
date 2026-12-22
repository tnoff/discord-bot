import logging
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

from opentelemetry.instrumentation.logging.handler import LoggingHandler
import pytest

from discord_core.cli._lib.common import (
    parse_and_validate_config, setup_logging, setup_observability, setup_profiling, require_discord_token,
)
from discord_core.exceptions import DiscordBotException
from discord_core.utils.common import GeneralConfig
from discord_core.utils.pod_lifecycle import PodName


def test_require_discord_token_returns_token():
    '''A gateway process gets its token back when one is configured.'''
    assert require_discord_token(GeneralConfig(discord_token='abctoken')) == 'abctoken'


def test_require_discord_token_raises_when_missing():
    '''A gateway process with no token fails with a clear error, not a discord.py one.'''
    with pytest.raises(DiscordBotException, match='discord_token is required'):
        require_discord_token(GeneralConfig())


def _drop_handlers(*names):
    for name in names:
        lg = logging.getLogger(name)
        for h in list(lg.handlers):
            lg.removeHandler(h)
            try:
                h.close()
            except Exception:  # pylint: disable=broad-except
                pass
        lg.propagate = True


def _make_config(tmp_dir):
    return GeneralConfig(
        discord_token='abctoken',
        logging={
            'log_dir': tmp_dir,
            'log_file_count': 1,
            'log_file_max_bytes': 10 * 1024,
            'log_level': 10,
        },
    )


def test_setup_logging_attaches_otlp_to_main_and_discord_bot():
    '''main + discord_bot get a LoggingHandler when logger_provider passed.'''
    _drop_handlers('main', 'discord_bot', 'discord')
    with TemporaryDirectory() as tmp_dir:
        cfg = _make_config(tmp_dir)
        setup_logging(cfg, logger_provider=MagicMock())
        for name in ('main', 'discord_bot'):
            assert any(isinstance(h, LoggingHandler) for h in logging.getLogger(name).handlers), \
                f'expected LoggingHandler on {name}'
    _drop_handlers('main', 'discord_bot', 'discord')


def test_setup_logging_disables_propagate_to_avoid_double_export():
    '''main + discord_bot don't propagate so root's OTLP handler doesn't double-export WARNING+.'''
    _drop_handlers('main', 'discord_bot', 'discord')
    with TemporaryDirectory() as tmp_dir:
        cfg = _make_config(tmp_dir)
        setup_logging(cfg, logger_provider=MagicMock())
        assert logging.getLogger('main').propagate is False
        assert logging.getLogger('discord_bot').propagate is False
    _drop_handlers('main', 'discord_bot', 'discord')


def test_setup_logging_ships_discord_gateway_logs_at_info():
    '''Gateway/voice sub-loggers are lowered to INFO so discord.py voice-drop
    diagnostics ship past the third-party WARNING gate; the discord tree does not
    propagate so those records aren't double-exported via root.'''
    _drop_handlers('main', 'discord_bot', 'discord')
    for name in ('discord.gateway', 'discord.voice_state', 'discord.voice_client', 'discord.client'):
        logging.getLogger(name).setLevel(logging.NOTSET)
    with TemporaryDirectory() as tmp_dir:
        cfg = _make_config(tmp_dir)
        setup_logging(cfg, logger_provider=MagicMock())
        assert logging.getLogger('discord').propagate is False
        for name in ('discord.gateway', 'discord.voice_state', 'discord.voice_client', 'discord.client'):
            assert logging.getLogger(name).level == logging.INFO, f'expected INFO on {name}'
    _drop_handlers('main', 'discord_bot', 'discord')


def test_setup_logging_no_otlp_logger_still_works():
    '''Calling setup_logging without a logger_provider does not attach LoggingHandler.'''
    _drop_handlers('main', 'discord_bot', 'discord')
    with TemporaryDirectory() as tmp_dir:
        cfg = _make_config(tmp_dir)
        setup_logging(cfg, logger_provider=None)
        for name in ('main', 'discord_bot'):
            assert not any(isinstance(h, LoggingHandler) for h in logging.getLogger(name).handlers)
    _drop_handlers('main', 'discord_bot', 'discord')


def test_setup_observability_threads_logger_provider_from_otlp_into_logging():
    '''setup_otlp's logger_provider must reach setup_logging, else main/discord_bot
    (and the cog-less dispatcher process) export nothing over OTLP.'''
    provider = MagicMock(name='logger_provider')
    with patch('discord_core.cli._lib.common.setup_otlp', return_value=provider) as mock_otlp, \
            patch('discord_core.cli._lib.common.setup_logging') as mock_logging, \
            patch('discord_core.cli._lib.common.setup_profiling'):
        cfg = MagicMock(name='general_config')
        setup_observability(cfg)
        mock_otlp.assert_called_once_with(cfg)
        mock_logging.assert_called_once_with(cfg, logger_provider=provider)


def _profiling_config(gc_census):
    '''MagicMock GeneralConfig with only the gc_census monitoring block populated.'''
    cfg = MagicMock(name='general_config')
    # Null the other two blocks so their setup_profiling branches short-circuit
    # (a bare MagicMock would look "enabled" and spawn real profiler threads).
    cfg.monitoring.memory_profiling = None
    cfg.monitoring.process_metrics = None
    cfg.monitoring.gc_census = gc_census
    return cfg


def test_setup_profiling_starts_gc_census_when_enabled():
    '''gc_census.enabled starts a GcCensusProfiler with the configured params.'''
    gc_census = MagicMock(enabled=True, interval_seconds=300, top_n=25)
    cfg = _profiling_config(gc_census)
    with patch('discord_core.cli._lib.common.GcCensusProfiler') as profiler_cls:
        setup_profiling(cfg, MagicMock())
    profiler_cls.assert_called_once_with(interval_seconds=300, top_n=25)
    profiler_cls.return_value.start.assert_called_once_with()


def test_setup_profiling_skips_gc_census_when_absent():
    '''No gc_census block -> GcCensusProfiler is never constructed.'''
    cfg = _profiling_config(None)
    with patch('discord_core.cli._lib.common.GcCensusProfiler') as profiler_cls:
        setup_profiling(cfg, MagicMock())
    profiler_cls.assert_not_called()


def test_parse_and_validate_config_returns_settings_and_general_config(tmp_path):
    '''A valid file comes back raw alongside its validated general section.'''
    config_file = tmp_path / 'config.yml'
    config_file.write_text('general:\n  discord_token: abctoken\nmusic:\n  enabled: true\n')
    settings, general_config = parse_and_validate_config(str(config_file))
    assert settings['music'] == {'enabled': True}
    assert general_config.discord_token == 'abctoken'


def test_parse_and_validate_config_rejects_invalid_general_section(tmp_path, capsys):
    '''A general section that fails the schema raises DiscordBotException and says why on stderr.'''
    config_file = tmp_path / 'config.yml'
    config_file.write_text('general:\n  intents: not-a-list\n')
    with pytest.raises(DiscordBotException, match='Invalid general config'):
        parse_and_validate_config(str(config_file))
    assert 'general section does not match schema' in capsys.readouterr().err


def test_setup_observability_names_the_pod_on_the_lifecycle_when_given_one():
    '''The pod is STARTING from the top of its entrypoint, not only from run_pod.'''
    with patch('discord_core.cli._lib.common.setup_otlp'), patch('discord_core.cli._lib.common.setup_logging'), \
            patch('discord_core.cli._lib.common.setup_profiling'), \
            patch('discord_core.cli._lib.common.POD_LIFECYCLE') as lifecycle:
        setup_observability(MagicMock(name='general_config'), PodName.DB)
        lifecycle.begin.assert_called_once_with('db')


def test_setup_observability_leaves_the_lifecycle_alone_without_a_pod():
    '''A caller that has not adopted the lifecycle is not named.'''
    with patch('discord_core.cli._lib.common.setup_otlp'), patch('discord_core.cli._lib.common.setup_logging'), \
            patch('discord_core.cli._lib.common.setup_profiling'), \
            patch('discord_core.cli._lib.common.POD_LIFECYCLE') as lifecycle:
        setup_observability(MagicMock(name='general_config'))
        lifecycle.begin.assert_not_called()
