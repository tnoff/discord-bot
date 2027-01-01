# Setup

This project is made up of seven pods that work together: `discord-gateway` (Discord
gateway and cogs), `discord-commands` (runs the commands the gateway forwards),
`discord-dispatcher`, `discord-db`, `discord-broker`, `discord-downloader`, and
`discord-search`. It is not a standalone install — assume all seven need to be
built and running. See [HA architecture](./architecture.md)
for what each pod does and how they talk to each other.

## Docker Compose

Docker Compose is the quickest way to get the whole stack up — it builds and
wires together the pods (plus Redis and Postgres) for you, rather than
you standing up each HTTP dependency by hand:

```bash
$ git clone https://github.com/tnoff/discord-bot.git
$ cd discord-bot
$ cp docker/.env.example docker/.env      # Discord token + music creds; leave MULLVAD_* blank
$ docker compose -f docker/docker-compose.multiprocess.yml --profile local up -d --build
```

`docker/docker-compose.multiprocess.yml` starts the full split. The downloader
comes in two flavours behind two **mutually exclusive profiles** — pick one; the
core services have no profile and always start:

| Service | Profile | Image | Purpose |
|---------|---------|-------|---------|
| `redis` | — | `redis:7-alpine` | Shared state; persisted via named volume |
| `postgres` | — | `postgres:16-alpine` | Bare postgres — **no `discord-db` service sits on top of it** (see caveat below) |
| `dispatcher` | — | `Dockerfile.dispatcher` | HTTP server + Redis worker; makes outbound Discord REST calls on the bot's behalf |
| `broker` | — | `Dockerfile.broker` | S3 media checkout/release; persists download results and hands finished downloads to the player (`DownloadResultWorker`) |
| `search` | — | `Dockerfile.search` | Standalone search tier; the commands pod posts `!play` inputs and search-queue work to it, it expands inputs and queues each track (to the downloader, the player on a cache hit, or its own search queue), and resolutions return via the broker |
| `commands` | — | `Dockerfile.commands` | Runs the commands the gateway forwards (no Discord token); replies through the dispatcher |
| `bot` | — | `Dockerfile.gateway` | Holds the actual Discord gateway connection and the voice player; parses commands and forwards them; plays what the broker has queued |
| `downloader-direct` | `local` | `Dockerfile.downloader` | Download worker with no tunnel — default egress, **no Mullvad key** |
| `gluetun` | `vpn` | `qmcgaw/gluetun` | One Mullvad WireGuard tunnel; `downloader-vpn` shares its netns |
| `downloader-vpn` | `vpn` | `Dockerfile.downloader` | Download worker, in-tunnel, per-download SOCKS5 exits (prod shape) |

**This compose file has no `db` service.** `discord-db` (`Dockerfile.db`, port
8085) is a real, separate pod in production, but nothing in
`docker/docker-compose.multiprocess.yml` builds or runs it — the `postgres`
service above is bare postgres with no HTTP API in front of it. Since
the commands pod's `run()` hard-requires `general.database_http_url` (and the
broker needs it to record plays), the `commands` and `broker` services as
checked in cannot actually reach a database through this compose file; the
`bot` service needs none. Treat the compose file's database wiring as incomplete rather than a
working reference until a `db` service is added.

**Contributor default — no Mullvad account needed:**

```bash
cp docker/.env.example docker/.env      # Discord + music creds; leave MULLVAD_* blank
docker compose -f docker/docker-compose.multiprocess.yml --profile local up -d --build
```

**Prod shape, with per-download Mullvad exits:**

```bash
cp docker/.env.example docker/.env      # ...plus a real MULLVAD_WG_PRIVATE_KEY
docker compose -f docker/docker-compose.multiprocess.yml --profile vpn up -d --build
```

gluetun never reports healthy without a real Mullvad key and the downloader is
gated on `service_healthy`, which is why the pair sits behind a profile: without
it, a contributor with no key cannot bring the stack up at all.

Both flavours answer to the network alias **`downloader-host`**, so
`discord.bot.cnf` points at `http://downloader-host:8083` either way (for the
tunnel flavour the alias lives on `gluetun`, since `downloader-vpn` shares its
netns and has no network identity of its own). Nothing in the bot config changes
when you switch profiles.

Config files go in `volumes/cnf/` (copy the `docker/*.cnf.example` files):
`discord.dispatcher.cnf`, `discord.broker.cnf`, `discord.search.cnf`,
`discord.commands.cnf`, `discord.bot.cnf`, and the downloader config for your profile —
`discord.downloader.direct.cnf` for `local`, `discord.downloader.cnf` (which
carries the `mullvad-socks5` egress block, see
[Egress Modes](./cogs/music.md#egress-modes)) for `vpn`. Each is mounted at
`/opt/discord/cnf/discord.cnf` in its container.

### Startup order

There is no single linear order — each service's `depends_on` only names
what it actually needs, and compose only serializes along those edges:

| Service | Waits on | Condition |
|---|---|---|
| `redis`, `postgres` | — | (no dependencies) |
| `dispatcher` | `redis` | started |
| `commands` | `dispatcher`, `broker`, `search` | healthy, started, started |
| `broker` | `redis`, `postgres` | started, healthy |
| `downloader-direct` (`local`), `search` | `redis`, `broker` | started, started |
| `downloader-vpn` (`vpn`) | `gluetun`, `redis`, `broker` | healthy, started, started |
| `bot` | `redis`, `dispatcher`, `commands` | started, healthy, started |

Two things worth calling out, since the pod diagram above could suggest
otherwise:

**`dispatcher` has no `depends_on` entry for `broker`, `downloader`, or
`search` at all** — it only waits on `redis`, so compose is free to start it
in parallel with `broker` rather than strictly after it.

**`bot` waits on `commands` but not on `broker`**, although the gateway is an
`HttpBrokerClient` of it (see [Components](architecture.md#components)), and it names no
downloader or search entry at all: the gateway no longer calls either, the
commands pod does. The broker has no startup gate because every `Http*Client`,
including `HttpBrokerClient`, routes its outbound calls through
`HttpClientMixin._call()`, which retries via `async_retry_broker_command()` — up
to 3 attempts with exponential backoff on a connection failure — so a call made
before the broker is ready fails and retries on that one call rather than
blocking startup. `dispatcher` is the one pod `bot` hard-gates on
(`condition: service_healthy`), even though `HttpDispatchClient` layers its own
circuit breaker on top of the same retry primitive; the compose file doesn't say
why dispatcher gets a startup gate and broker doesn't, so treat that as a real
asymmetry rather than an oversight until confirmed otherwise.

### Testing SOCKS5 egress

`downloader-vpn` runs `network_mode: service:gluetun`, so it egresses each download
through a different Mullvad exit's SOCKS5 over the one tunnel. gluetun keeps the
compose network off the tunnel (`FIREWALL_OUTBOUND_SUBNETS` + `DOT: off` /
`DNS_ADDRESS: 127.0.0.11`) so redis/broker stay reachable. Play a track, then watch
which exit each download left from:

```bash
docker compose -f docker/docker-compose.multiprocess.yml logs -f downloader-vpn | grep "egress via exit"
```

> **Note:** neither downloader config has an S3 bucket configured, so finished files stay local
> and won't play back (the bot can't read the downloader's disk). That's enough to
> validate egress; for real end-to-end playback add a MinIO service and a bucket to
> the downloader/broker/bot configs.

### Building a single pod's image

Building a single pod's Docker image directly (without Compose) is also
available:

```bash
$ docker build -f docker/Dockerfile.gateway .
```

See [Container runtime details](#container-runtime-details) for the
non-root user, volume permissions, and debug-build notes that apply either
way.

## Container runtime details

### Non-root user and volume permissions

Every image runs as a non-root `discord` user (UID/GID 1000). The entrypoint
script (`docker-entrypoint.sh`) creates its own subdirectories under
`/opt/discord` (`/opt/discord/cnf`, `/opt/discord/downloads`) if they don't
already exist, checks that mounted volumes are writable, and warns if they
aren't — so an empty host directory works, but it (and `/var/log/discord`)
must be owned by UID/GID 1000 on the host (`chown -R 1000:1000`), or the
container must be run with `--user $(id -u):$(id -g)`, which can itself
mismatch permissions baked into the image. See [Config File
Location](pods/common.md#config-file-location) for where each pod
expects its config mounted.
