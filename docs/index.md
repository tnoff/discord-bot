# Discord Bot

A Discord bot framework written in Python: a bot token, YAML configuration, database sessions and plugin support. It ships cogs for playing audio from YouTube and other media sites, Urban Dictionary lookups, Markov-chain message generation, automatic message deletion in chosen channels, and role-based access control.

It runs as **seven pods** that work together (gateway, dispatcher, broker, downloader, search, database and commands). Assume all seven are built and running. This site documents the application; how the pods are deployed on OKE (workloads, Redis, secrets, image pins, operations) is documented on the `discord` System's own TechDocs site.

## Start here

- [Setup](setup.md): the Docker Compose walkthrough that stands up the whole stack
- [Configuration](configuration.md): per-pod config files, database, logging, the cog include-list, intents and guild removal
- [Architecture](architecture.md): what each pod does, how they talk to each other, and container runtime details
- [CLI and application lifecycle](cli.md)
- [Message dispatcher](pods/message_dispatcher.md) and [download bundle messages](cogs/music/bundles.md): the dispatcher every pod uses
- [Monitoring and observability](monitoring/index.md)

## Cogs

| Cog | Docs |
|---|---|
| General (always loaded): `!hello`, `!roll <dice>`, `!meta` | [General](cogs/general.md) |
| Delete messages: a background loop in the dispatcher pod | [Delete messages](cogs/delete_messages.md) |
| Markov: `!markov speak`, `!markov on/off` | [Markov](cogs/markov.md) |
| Music: `!play`, `!skip`, `!stop`, `!history`, `!playlist ...` | [Music](cogs/music.md), with deep-dives on the [media broker](cogs/music/media_broker.md) and [flow](cogs/music/flow.md) |
| Role assignment: `!role add/remove/list/users/available` | [Role assignment](cogs/role.md) |
| Urban Dictionary: `!urban <term>` | [Urban Dictionary](cogs/urban.md) |

The repository README has the quick start; contributor material is under Development, Agents/Conventions and Contributing in the navigation.
