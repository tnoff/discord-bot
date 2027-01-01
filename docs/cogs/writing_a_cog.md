# Writing a cog

Cogs live only in `discord_gateway` now — there is no dispatcher-only cog
mode; `discord_dispatcher` runs a single Redis-backed worker
(`MessageDispatcher`), not a cog list. Two files change:

1. **`discord_core/utils/common.py`** — if you want the cog to be enabled
   via the typed Pydantic config, add a field to `IncludeConfig`. (Some
   cogs read `general.include.<name>` straight from the raw dict — see
   `discord_gateway/cogs/role.py`. The Pydantic field is optional but
   recommended.)

   ```python
   class IncludeConfig(BaseModel):
       my_cog: bool = False
   ```

2. **`discord_gateway/cli/_lib/cog_registry.py`** — append to
   `POSSIBLE_COGS`. There is no ordering requirement any more —
   `MessageDispatcher` isn't in this list at all, since it's a separate
   pod's own worker, not a cog.

   ```python
   POSSIBLE_COGS = [
       Markov,
       Music,
       ...
       MyCog,
   ]
   ```

3. **`discord_gateway/cogs/my_cog.py`** — implement the cog (see below).

## Cog skeleton

Every cog inherits `CogHelperBase` (`discord_gateway/cogs/common.py`) — there
is no separate database-aware subclass. The gateway's cogs reach no database: persistence belongs to the commands pod and the broker,
which call the db pod through HTTP store wrappers, not a local `AsyncEngine`. See [Dispatch
helpers](#dispatch-helpers) below for the dispatcher methods every cog gets.

```python
from discord_gateway.cogs.common import CogHelperBase
from discord_core.exceptions import CogMissingRequiredArg
from pydantic import BaseModel

class MyCogConfig(BaseModel):
    loop_sleep_interval: float = 300.0

class MyCog(CogHelperBase):
    def __init__(self, bot, settings, dispatcher):
        if not settings.get('general', {}).get('include', {}).get('my_cog', False):
            raise CogMissingRequiredArg('MyCog not enabled')
        super().__init__(bot, settings, dispatcher,
                         settings_prefix='my_cog',
                         config_model=MyCogConfig)
        # self.config.loop_sleep_interval now available
```

`CogHelperBase.__init__` provides:

- `self.bot`, `self.settings`, `self.dispatcher` (an `HttpDispatchClient`
  in the one entrypoint that actually builds cogs, `discord_gateway/cli/bot.py`)
- `self.logger` — name is the lowercase class name; config from
  `general.logging`
- `self.config` — Pydantic-validated cog config (if `config_model` supplied)

There is no `self.db_engine` — no cog holds a database connection.

## Dispatch helpers

Prefer the helpers over calling `async_retry_discord_message_command`
directly. They live on `CogHelperBase`:

```python
# Send (NORMAL priority, returns the content for early-exit patterns)
content = await self.dispatch_message(guild_id, channel_id, 'hello')

# Delete a message by ID (NORMAL priority)
await self.dispatch_delete(guild_id, channel_id, message_id)

# Fire-and-forget request/response (results land in self._result_queue —
# call self.register_result_queue() once in cog_load first)
await self.dispatch_channel_history(guild_id, channel_id, limit=100)
await self.dispatch_guild_emojis(guild_id)
```

The helpers route through `self.dispatcher`, injected at construction time —
in the one entrypoint that builds cogs (`discord_gateway/cli/bot.py`) that is
always an `HttpDispatchClient` talking to the `discord-dispatcher` pod. There
is no in-process fallback and no config toggle any more; `dispatch_http_url`
is a hard requirement of the bot process itself, checked before any cog is
even loaded. There is no helper that fetches an arbitrary Discord object: a
callable cannot be queued, and every call to Discord goes through a guild's
queue, so a fetch is a typed request (`dispatch_channel_history`,
`dispatch_guild_emojis`) whose result lands in `self._result_queue`.

There is no `send_funcs` method — it does not exist anywhere in
`CogHelperBase` or any cog.

## Background loops

A cog does not start its own tasks. It lists its jobs in `pod_workers()`, which returns `Worker`s
(`discord_core/cli/_lib/pod_runner.py`), and the pod runner starts, watches and drains them like any other pod's. Each
one is handed a stop event and a `LoopHealth`; wrap the one-iteration function in `return_loop_runner(func, self.bot,
self.logger, health=health, peer_unavailable=is_peer_unavailable)` (`discord_core/utils/common.py`), which calls it
again and again, backs off on an error, and reports every success to `health`. `Music.pod_workers()`
(`discord_gateway/cogs/music.py`) is the model to copy. `cog_unload` then tears down what the loops used, after the
drain has stopped them.

## Loop health and metrics

A loop registered this way is reported as `worker_healthy{worker=...}` and gates the pod's probes without anything
further: see [Background loop health](../monitoring/loop_health.md) and the [metrics reference](../monitoring/metrics_reference.md#worker_healthy).
A new metric name goes in `MetricNaming` in `discord_core/utils/otel.py`, and the pod's `telemetry.yaml` must describe
it ([Telemetry contract](../monitoring/telemetry.md)).
