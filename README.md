# Discord Bot

A discord bot framework written in python. Supports starting a bot via a token, configuration via YAML files, database sessions, and includes plugin support.

Includes some pre-written cogs for:

- Playing audio from YouTube and other media sites in voice channels
- Looking up words in Urban Dictionary
- Auto generating messages from channel history via Markov Chains
- Auto deletion of messages in specific channels
- Advanced Role Based Access Control

## Setup

This project is made up of seven pods that work together; assume all seven are built and running — see [docs/setup.md](./docs/setup.md) for the full walkthrough. Docker Compose is the quickest way to stand up the whole stack:

```bash
$ git clone https://github.com/tnoff/discord-bot.git
$ cd discord-bot
$ cp docker/.env.example docker/.env      # Discord token + music creds; leave MULLVAD_* blank
$ docker compose -f docker/docker-compose.multiprocess.yml --profile local up -d --build
```

Installing just the bot's own package via `pip` is **not recommended** — with seven inter-dependent pods, standing up the rest of the stack by hand is significantly more work than Compose does for you.

## Configuration

Each of the seven pods takes its own YAML config file — there is no single config
that runs "the bot" by itself. Only the bot and dispatcher pods require a real
Discord bot token (generate one via the
[discord developer portal](https://discord.com/developers/docs/topics/oauth2)) —
the bot for its gateway connection, the dispatcher to authenticate outbound
REST calls; the other five pods don't need one. Every pod's config supports
[pyaml-env](https://pypi.org/project/pyaml-env/) so values can come from an
environment variable instead of being written in plain text. See
each pod's page under [docs/pods/](./docs/pods/common.md) for its configuration
reference (and [shared config](./docs/pods/common.md#configuration-every-pod-reads): file location, logging,
health server), the [database](./docs/pods/db.md#database), and the gateway's cog include-list, intents and
guild-removal, and the [Monitoring Documentation](./docs/monitoring/index.md)
for OpenTelemetry setup.

## Help Page

To check the available functions, use `!help` command.

## Cogs

| Cog | Config key | Example commands | Docs |
|-----|------------|------------------|------|
| `General` | (always loaded) | `!hello`, `!roll <dice>`, `!meta` | [docs/cogs/general.md](./docs/cogs/general.md) |
| delete messages | `delete_messages` | (none — a background loop in the dispatcher pod) | [docs/cogs/delete_messages.md](./docs/cogs/delete_messages.md) |
| `Markov` | `markov` | `!markov speak`, `!markov on/off` | [docs/cogs/markov.md](./docs/cogs/markov.md) |
| `Music` | `music` | `!play`, `!skip`, `!stop`, `!history`, `!playlist ...` | [docs/cogs/music.md](./docs/cogs/music.md) |
| `RoleAssignment` | `role` | `!role add/remove/list/users/available` | [docs/cogs/role.md](./docs/cogs/role.md) |
| `UrbanDictionary` | `urban` | `!urban <term>` | [docs/cogs/urban.md](./docs/cogs/urban.md) |

The gateway only parses commands. Every command is forwarded to the `discord-commands` pod, which runs it
and replies through the dispatcher (see [HA architecture](./docs/architecture.md#the-commands-pod)). The
markov and delete-messages background loops run there too.

`CommandErrorHandler` loads unconditionally and has no user-facing commands.
`MessageDispatcher` is not one of the bot's cogs at all — it is the sole
worker of the separate `discord-dispatcher` pod, which sends and edits
Discord messages on the bot's behalf over HTTP. See
[Message dispatcher](./docs/pods/message_dispatcher.md).

## Additional docs

- [Setup](./docs/setup.md) — the Docker Compose walkthrough
- [Pods](./docs/pods/common.md) — one page per pod: lifecycle, health, configuration and scaling, plus what they share (config file and volume locations, logging)
- [HA architecture](./docs/architecture.md) — what each of the seven pods does, how they talk to each other, and container runtime details (non-root user, volume permissions, debug builds)
- [`CogHelperBase` reference (for developers)](./DEVELOPMENT.md#cog-skeleton)
- [Message dispatcher](./docs/pods/message_dispatcher.md)
- [Message dispatcher](./docs/pods/message_dispatcher.md) and [download bundle messages](./docs/cogs/music/bundles.md) — the dispatcher every pod uses, and the bundle the broker builds on it
- [Monitoring and observability](./docs/monitoring/)
- Music deep-dives: [overview](./docs/cogs/music.md), [media broker](./docs/cogs/music/media_broker.md), [flow](./docs/cogs/music/flow.md)
- For setup, tests, and contributing: [DEVELOPMENT.md](./DEVELOPMENT.md)
- For agent-specific guidance: [AGENTS.md](./AGENTS.md)