# Media Request Trace Linking

Explains how OpenTelemetry span links connect the full lifecycle of a music
request — from the Discord command that triggered it through download and
into the audio player — across async task boundaries where normal
parent-child relationships are not possible. The same underlying link
mechanism also carries trace context across the dispatcher's HTTP+Redis
hop; see [Dispatcher trace propagation](#dispatcher-trace-propagation) below
for that specific case.

## Background

The music pipeline is split across pods now, not just background tasks
within one process: search happens in the `discord-search` pod, downloads in
the `discord-downloader` pod, and `discord-gateway` (the bot) only submits
requests and later consumes results. Within the bot, `_result_task` and
`_search_result_task` are the two consumers pulling those results back; there
is no `_youtube_search_task` or `_download_task` any more — those became
`discord_search/workers/youtube_music_search_driver.py` and
`discord_downloader/interfaces/download_protocols.py` in their own pods.

Because none of this runs in the same process as the originating Discord
command, and is not awaited by it, there is no active parent span when a
downstream span is created — whether it's a background task in the same
process or a worker in a different pod entirely. Spans created there appear
as completely separate, unconnected traces in any OTEL backend.

Span **links** solve this. A link is a peer reference — it says "this span
was caused by span X in trace Y" without making it a child. Each background
span carries a link back to the command span that submitted the request, so
you can navigate the full journey from a single request in your trace backend.

## Parent or link

A span's relationship to the work that caused it is one of two things, and the choice is made by the shape of the
hop, not by convenience:

- **Parent** when the hop is one-to-one, bounded and prompt. The work belongs to the same unit, so its spans share a
  trace and read top to bottom.
- **Link** when the hop fans out (one command, many tracks), when the wait is unbounded (a track sits in the guild's
  queue until it is its turn), or when the work starts after the request has already been answered. A trace that
  spans any of these has hundreds of children or lasts hours, and stops being readable (or fits in the backend's
  trace limits) long before the story ends.

Applied to a track:

| Hop | Relationship |
|---|---|
| gateway command → `commands.accept` | parent (HTTP header) |
| `commands.accept` → `commands.run` | link (answered 202, runs later) |
| `commands.run` → each track's `search.enqueue_media_request` | link (one command, many tracks) |
| `search.enqueue_media_request` → search → `downloader.process_request` → `broker.process_download_result` | **parent**: one track, bounded; the track's root is stamped on `MediaRequest.trace_parent` |
| download result → `music.play_track` | link, to the command and to the track's root (can wait for hours) |
| a task's work that outlives the span that started it (the player loop, a guild worker, a scheduled delete) | its own root, started with an empty context |

So a track is one trace: `search.enqueue_media_request` is its root, and the search, the download (with
`downloader.create_source` under it) and the broker's result hang from it as direct children. Each of them still
links back to the command, and the play links into the track's trace. To see everything for one track across every
trace, search `{ span.music.media_request.uuid = "<uuid>" }`.

A retried download is a new `downloader.process_request` under the same root, so the attempts are siblings.

## How context is captured and carried

### 1. Capture at enqueue time — `SearchInputRequest.span_context`

```
discord_commands/utils/media_enqueuer.py :: _post_input()
```

The commands pod hands the search pod one `SearchInputRequest` per command, and the
context is captured into it there; the search pod writes it onto every track it
queues. While the command's span (e.g. `music.play`) is still active, `capture_span_context()` snapshots the current span as a
plain dict:

```python
{'trace_id': int, 'span_id': int, 'trace_flags': int}
```

This dict is stored on `MediaRequest.span_context`. It is JSON-serialisable
and Pydantic-compatible, so it travels with the request through any queue.

The capture happens once per batch and is written to every request in the
batch that does not already have a context set. The MediaRequest carries this
dict wherever it travels — including over HTTP/Redis to the `discord-search`
and `discord-downloader` pods, since it's JSON-serialisable — so the link
survives the pod boundary the same way it survived the old in-process queue
boundary. The existing guard in `discord_downloader/interfaces/download_protocols.py`
(`DownloadWorkerBase.submit()`) acts as a fallback for any path that
bypasses the search pod's track worker.

### 2. Reconstruct links from context — `span_links_from_context()`

```
discord_core/utils/otel.py :: span_links_from_context(span_context)
```

When a background task creates a span it calls this helper, which
reconstructs a `trace.Link` from the stored dict. If the dict is `None` or
the IDs are zero (invalid), an empty list is returned and the span is created
without links — no error is raised.

## Span chain for a typical request

### Direct YouTube / URL path

```
music.play_  (SERVER)                    ← @command_wrapper, Discord ctx attributes, discord-gateway pod
  │
  │  [MediaRequest.span_context captured here]
  │
  └─ [link] downloader.create_source  (CLIENT)   ← yt-dlp call, discord-downloader pod
               └─ [link] broker.process_download_result  (CONSUMER)  ← discord-broker pod, takes the result off its list
```

### YouTube Music search path

Requests that are not a direct URL or YouTube link go through the YT Music
search queue first:

```
music.play_  (SERVER)                                       ← discord-gateway pod
  │
  │  [MediaRequest.span_context captured here]
  │
  └─ [link] music.search_youtube_music  (CLIENT)    ← discord-search pod
               └─ [link] downloader.create_source  (CLIENT)  ← discord-downloader pod
                            └─ [link] broker.process_download_result  (CONSUMER)  ← discord-broker pod
```

If a YT Music search is rate-limited and retried, `search_youtube_music` is
called again for the same request. Each retry produces a new linked span so
you can see every attempt.

### Playlist play path

```
music.playlist play  (SERVER)
  │
  │  [MediaRequest.span_context captured here, same context for all items in the batch]
  │
  └─ [link] downloader.create_source  (CLIENT)  ← one span per playlist item, discord-downloader pod
  └─ [link] downloader.create_source  (CLIENT)
  ...
```

#### Enqueue: one trace per item

The gateway forwards the command to `discord-commands`, which hands the input to the search
pod. The pod's track worker (`SearchTrackWorker`) registers each item with the broker and
queues it. Those calls are synchronous HTTP, so they would normally be children of one
long-running span, and a 48-song playlist produced one 279-span trace across the gateway,
commands, broker, search and dispatcher pods.

Instead each item runs under its own root span, `search.enqueue_media_request`
(INTERNAL), started with an empty context so it opens a new trace, with a span
link back to the command's span:

```
commands.run  (CONSUMER)                      ← the command, inside the /play trace (now small)
  ├─ [link] search.enqueue_media_request    ← item 1: broker.register_request, search submit, ...
  ├─ [link] search.enqueue_media_request    ← item 2
  └─ ...
```

A trace per item stays a handful of spans however long the playlist is. Click the
link on an item's root span to reach the command. The command's own trace no
longer lists the items, so find them by searching the item span's link or by its
`music.media_request.uuid` attribute. Items are still linked, as before, from the
download and search spans through `MediaRequest.span_context`.

## Span reference

| Span name | Kind | Pod / location | Notes |
|-----------|------|----------|-------|
| `music.play_` | SERVER | `discord-gateway`, `discord_gateway/cogs/music.py` | Created by `@command_wrapper`; carries full Discord context attributes |
| `music.search_youtube_music` | CLIENT | `discord-search`, `discord_search/workers/youtube_music_search_driver.py` | Only present for non-URL searches; marked ERROR on rate-limit failure |
| `downloader.create_source` | CLIENT | `discord-downloader`, `discord_downloader/interfaces/download_protocols.py` | yt-dlp download; carries media request attributes |
| `broker.process_download_result` | CONSUMER | `discord-broker`, `discord_broker/workers/download_result_worker.py` | Routes completed result to the guild's queue or the playlist, or reports the failure to the user |

The search pod's `search.enqueue_media_request` span covers a track's cache check and download submit, including a resolved search, which `commands.process_search_results` used to cover.

Other spans `discord_gateway/cogs/music.py` emits (
`music.resume_player_session`,
`music.get_player`, `music.ensure_player`, `music.cleanup`,
`music.cog_unload`) follow the same `span_links_from_context` pattern where
they carry a `MediaRequest`; see the source for the current full list rather
than treating this table as exhaustive.

## Navigating linked spans in a trace backend

Most backends (Grafana Tempo, Jaeger, Honeycomb) display links as clickable
references on the span detail panel.

**From a background span to the originating command:**
Open any of the background spans (e.g. `music.create_source`), find the
Links section, and follow the link to the `music.play_` span and its trace.

**From the command to downstream spans:**
Most backends do not index links bidirectionally, so you cannot directly
click from `music.play_` to its linked children. Use the `trace_id` from the
originating span as a search term, or search for
`media_request.uuid` attribute — all spans in the chain set this attribute
via `media_request_attributes()`.

## Span attributes set on all media request spans

These attributes are set via `media_request_attributes()` and appear on
every span in the chain:

| Attribute | Source |
|-----------|--------|
| `music.media_request.uuid` | `MediaRequest.uuid` |
| `music.media_request.search_string` | Raw user input |
| `music.media_request.requester` | Discord user ID |
| `music.media_request.guild` | Discord guild ID |
| `music.media_request.search_type` | `YOUTUBE`, `DIRECT`, `YOUTUBE_MUSIC`, etc. |

The originating command span additionally carries Discord context attributes
(`discord.author`, `discord.channel`, `discord.guild`,
`discord.context.command`, `discord.context.message`) set by
`@command_wrapper`.

## Command forwarding

A command that runs in the commands pod crosses the same kind of boundary, with
the same two techniques:

- `HttpCommandsClient` injects the active span's `traceparent` into
  `POST /commands/{command}`, and the commands pod opens a `commands.accept`
  (`SERVER`) span as a child of the gateway's command span. That span closes
  when the pod answers 202, because the command has only been queued.
- The command runs later, on the guild's worker task, so there is no active
  parent. The gateway also sends `capture_span_context()` in the request body,
  and the pod opens `commands.run` (`CONSUMER`, attributes `music.guild_id`,
  `command.name`, `command.request_id`) with a `trace.Link` back to the
  gateway's command span via `span_links_from_context()`. An exception inside the
  handler is logged and sets that span's status to `ERROR`.
- The reply the command sends goes through `dispatcher_reply`, which captures
  the context inside `commands.run`, so the dispatcher's worker span links back
  to the command that caused it.

Dashboards that group by `<cog>.<command>` keep working for the gateway's own
spans; look for `commands.run` with `command.name` to see the pod's side of a
moved command.

## Dispatcher trace propagation

Distinct from the media-request pipeline above, but built on the same
`span_links_from_context()` primitive: the dispatcher hop uses two different
techniques depending on whether the call is fire-and-forget or awaitable.

### Fire-and-forget (send, delete, mutable updates)

W3C `traceparent` headers flow from cog pod → dispatcher pod → Redis payload:

- `HttpDispatchClient` (via `HttpClientMixin._trace_headers()`) injects the
  active span's traceparent into every outbound POST with
  `opentelemetry.propagate.inject()`.
- `DispatchHttpServer` extracts it with
  `opentelemetry.propagate.extract(request.headers)` and opens a
  `SpanKind.SERVER` span for the handler
  (`discord_dispatcher/servers/dispatch_server.py`).
- The request is then enqueued to Redis for async execution, so the handler
  span has already closed by the time a worker picks up the payload — there
  is no active parent to inherit from. Handlers reuse the same mechanism
  the `SearchInputRequest` uses above: the span context is captured into
  the payload's `span_context` dict and reconstructed as a `trace.Link` via
  `span_links_from_context()` when the worker span opens
  (`discord_dispatcher/workers/message_dispatcher.py`).

### Awaitable fetches (channel history, guild emojis)

These block the caller on a result, so they stay on the header-propagation
path throughout instead of detaching into a link: `dispatch_client.fetch_history`
/ `fetch_emojis` (CLIENT, `discord_core/clients/dispatch_client_base.py`)
open while the traceparent header is in flight; the dispatcher's matching
`dispatch.fetch_history` / `fetch_emojis` (SERVER) handler spans extract it
the same way as the fire-and-forget handlers, and the eventual Redis-worker
execution span still links back via `span_context`, same as every other
handler.

### Span reference

Every dispatcher span, with its kind, attributes and what it covers, is on the generated
[Dispatcher telemetry](telemetry/dispatcher.md) page, checked against the pod's tests (see
[Telemetry contract](telemetry.md)). `dispatch_client.*` lives in `discord_core` (`DispatchClientBase`) and is
reachable from any pod that constructs an `HttpDispatchClient` (the gateway, the broker and the db pod do). In practice
only the db pod's markov loop calls the history/emoji fetch path today; the gateway's cogs and the broker only send.

Redis commands issued by the dispatcher (and by the broker, downloader, and
search pods) are traced automatically by `RedisInstrumentor`, one CLIENT
span per command — see [OTLP configuration](./otlp_configuration.md#high-volume-span-filtering)
for why that volume is filtered at the collector rather than in-process,
and note that instrumentation is enabled process-wide (every pod, when OTLP
is on) even though only the pods that actually issue Redis commands produce
any spans from it.

## Implementation files

| File | Role |
|------|------|
| `discord_core/utils/otel.py` | `capture_span_context()`, `span_links_from_context()` |
| `discord_core/types/media_request.py` | `MediaRequest.span_context` field |
| `discord_commands/utils/media_enqueuer.py` | Capture in `_post_input()` |
| `discord_search/workers/search_track_worker.py` | Per-item `search.enqueue_media_request` root span, linked to the command |
| `discord_broker/workers/download_result_worker.py` | Links in `hand_off()` |
| `discord_search/workers/youtube_music_search_driver.py` | `music.search_youtube_music` span, `discord-search` pod |
| `discord_downloader/interfaces/download_protocols.py` | Fallback capture in `DownloadWorkerBase.submit()`; `downloader.create_source` span, `discord-downloader` pod |
| `discord_core/clients/http_client_base.py` | `_trace_headers()` — W3C traceparent injection shared by every `Http*Client` |
| `discord_dispatcher/servers/dispatch_server.py` | Header extraction + `SpanKind.SERVER` handler spans (`dispatch.*`) |
| `discord_core/clients/dispatch_client_base.py` | `dispatch_client.fetch_history` / `fetch_emojis` (CLIENT) |
| `discord_dispatcher/workers/message_dispatcher.py` | `message_dispatcher.*` (INTERNAL) worker execution spans |

## Spans not statically determinable

<!-- BEGIN GENERATED(exempt-span-appendix) by tests/checks/test_span_census.py. Do not edit this block by hand.
     Regenerate with: UPDATE_SPAN_CENSUS=1 pytest tests/checks/test_span_census.py -->

Every `otel_span_wrapper`/`async_otel_span_wrapper` call site this
census can't reduce to a literal string, repo-wide -- not just the
dispatcher. Each one is a genuine runtime value (a route name passed
as a parameter, a Discord command name resolved from `ctx`), not a
gap in the resolver: see `ci/_otel_resolve.py` for exactly
which constructs it does and does not follow.

| Source | Why | Expression |
|---|---|---|
| `discord_core/clients/http_client_base.py:96` | span name not statically determinable | `name` |
| `discord_core/clients/http_store_base.py:137` | span name not statically determinable | `f'{self.SPAN_PREFIX}.{route}'` |
| `discord_core/servers/base.py:139` | span name not statically determinable | `name` |
| `discord_core/utils/otel.py:365` | span name not statically determinable | `span_name` |
| `discord_core/utils/retry.py:152` | span name not statically determinable | `span_name or f'{OTEL_SPAN_PREFIX}.retry_broker_command'` |
| `discord_core/utils/track_queuer.py:54` | span name not statically determinable | `f'{self.span_prefix}.add_source_to_player'` |
| `discord_gateway/clients/http_commands_client.py:97` | span name not statically determinable | `span_name` |
| `discord_gateway/utils/otel_command.py:64` | span name not statically determinable | `span_name` |

<!-- END GENERATED(exempt-span-appendix) -->
