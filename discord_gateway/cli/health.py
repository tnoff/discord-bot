'''
HealthServer factory for the bot/full entry-points.

Lives in its own module because importing ``discord_core.cli._lib.common`` used
to pull sqlalchemy in transitively via ``servers.health_server``. That chain is
gone -- HealthServer probes no peer at all -- so the split no longer earns its keep
on those grounds. It stays
because the other pods build their health servers without the gateway's, and have
no reason to import a factory for a server they do not use.
'''
from discord.ext.commands import Bot

from discord_core.cli._lib.pod_setup import enabled_health_server_config
from discord_core.utils.common import GeneralConfig

from discord_gateway.servers.health_server import HealthServer


def setup_health_server(bot: Bot, general_config: GeneralConfig):
    '''Return a HealthServer if monitoring.health_server.enabled, else None.'''
    health = enabled_health_server_config(general_config)
    if health is None:
        return None
    return HealthServer(bot, port=health.port, bind_address=health.bind_address)
