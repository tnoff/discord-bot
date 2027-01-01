'''
Setup steps every pod's entrypoint repeats, in one place.

Each pod reads the same few things out of its config before it hands a ``PodSpec`` to the pod runner: whether the
health server is on, whether Redis is configured, where its HTTP server binds. They used to be written out in each
``cli/<pod>.py``, and a copy drifts silently (the dispatcher's own Redis check said something different from the
others', and the broker had none). The pods that only differ in what they build call these instead.
'''
from typing import Optional

from discord_core.cli._lib.common import parse_and_validate_config
from discord_core.clients.http_client_base import enable_request_spans
from discord_core.clients.redis_client import RedisManager
from discord_core.exceptions import DiscordBotException
from discord_core.servers.redis_health_server import RedisPingHealthServer
from discord_core.utils.common import GeneralConfig, MonitoringHealthServerConfig


def load_pod_config(config_file: str) -> tuple[dict, GeneralConfig]:
    '''What every pod's ``main`` does first: turn on the per-call request spans, then read and validate the config.

    Spans go first so that a client built while the config is still being read already names its CLIENT span by
    route. Returns the raw settings and the validated ``GeneralConfig``, as ``parse_and_validate_config`` does.
    '''
    enable_request_spans()
    return parse_and_validate_config(config_file)


def require_redis_manager(general_config: GeneralConfig, mode_label: str) -> RedisManager:
    '''Build the pod's RedisManager, or fail loudly when redis is unconfigured.

    A Redis-backed pod has no in-process fallback worth starting: without redis it would idle forever looking
    healthy, or fail later with an error that does not name the missing config.
    '''
    if not (general_config.redis_url or general_config.redis_sentinel):
        raise DiscordBotException(f'Redis required for {mode_label} HA mode')
    return RedisManager.from_general_config(general_config)


def enabled_health_server_config(general_config: GeneralConfig) -> Optional[MonitoringHealthServerConfig]:
    '''The ``monitoring.health_server`` block when it is enabled, else None.

    Every pod decides whether to build its health server from this, so the four ways of writing the same
    three-part check do not have to agree by hand.
    '''
    monitoring = general_config.monitoring
    if monitoring and monitoring.health_server and monitoring.health_server.enabled:
        return monitoring.health_server
    return None


def build_redis_health_server(general_config: GeneralConfig,
                              redis_manager: RedisManager,
                              pod: str) -> RedisPingHealthServer | None:
    '''Build the /health + /ready server when monitoring.health_server is enabled.

    HealthServerBase folds the LoopHealth registry into the probe for free, so a registered-but-stalled loop 503s
    the pod through this server. Every pod that only pings Redis uses this one class, and `pod` is what names it:
    there is a class per pod only where the probe itself differs (the gateway's connection check, the db's ping).
    '''
    health = enabled_health_server_config(general_config)
    if health is None:
        return None
    return RedisPingHealthServer(redis_manager, port=health.port, bind_address=health.bind_address, pod=pod)


def database_http_urls(general_settings: dict) -> list[str]:
    '''The db pod URLs a pod's stores talk to, in shard order: ``database_http_urls``, or the one ``database_http_url``.

    Empty when neither is set (a pod that can run without a db). Setting both is refused: one of them would be
    ignored, and which one is not something a config should leave to the reader.
    '''
    urls = general_settings.get('database_http_urls')
    url = general_settings.get('database_http_url')
    if urls and url:
        raise DiscordBotException('set general.database_http_urls or general.database_http_url, not both')
    if urls:
        return list(urls)
    return [url] if url else []


def server_bind(settings: dict, key: str, default_port: int) -> tuple[str, int]:
    '''The (host, port) a pod's HTTP server binds, from ``general.<key>`` (``{host, port}``).

    The host defaults to every interface on purpose: the other pods reach this one across the docker or
    kubernetes network, and a deployment that wants less sets ``host``.
    '''
    cfg = (settings.get('general') or {}).get(key) or {}
    # bandit B104: '0.0.0.0' default is intentional; override with general.<key>.host
    return cfg.get('host', '0.0.0.0'), int(cfg.get('port', default_port))  # nosec B104
