# Download bundle messages

When a user queues a playlist, an album or a search, the bot keeps **one set of Discord messages** that shows how every
track is doing and edits it in place as they progress. That set is a *bundle*. It is built by the [broker](../../pods/broker.md)
and sent to Discord through the [dispatcher](../../pods/message_dispatcher.md), so it is the same whichever pod queued the tracks.

This page covers the bundle itself: what it holds, how its rows keep their place, and how it ends. How the dispatcher
turns a new rendering into the fewest Discord calls is in [Mutable bundles](../../pods/message_dispatcher.md#mutable-bundles) and
[Minimizing API calls](../../pods/message_dispatcher.md#minimizing-api-calls). The state a request moves through is in
[Media Broker](media_broker.md).

## What a bundle is made of

Two classes in `discord_broker/workers/media_bundle.py`:

- **`BundleState`** is the persisted data (Pydantic). The broker stores it in Redis under the bundle's uuid, separate from
  the registry entry of each request, so it outlives any one pod. It holds the guild and channel, the `input_string` the user
  typed, the counters (`total`, `completed`, `failed`, `rejected`, `discarded`), one `BundledRequestState` per request, and the
  flags that say where the bundle is in its life (`all_requests_enqueued`, `expected_total`, `stopped`, `is_shutdown`,
  `summary_dispatched`).
- **`BundleRenderer`** wraps a `BundleState` with a transient `DapperTable` and produces the message text. It is rebuilt from the
  state every time, so a bundle loaded from Redis lands with the same layout the pod that saved it had.

A `BundledRequestState` embeds a **snapshot** of the `MediaRequest` plus where its row sits: `table_index`,
`row_collection_index` and `row_index_in_collection`. The snapshot and the registry's copy are independent JSON blobs, so every
broker operation that changes a request also syncs it into its bundle (under a per-bundle Redis lock), or the bundle's copy goes
stale and the counters stop moving.

`rejected` counts requests that reached FAILED because the *video* was declined (too long, banned, private, age restricted,
unavailable, format missing) rather than because the download broke. They are counted apart from `failed`, render as
"Media request rejected", and the banner tail reads `N failed, M rejected` (the `0 failed` half is dropped when nothing failed).

## What the user sees

Row 0 is a banner and each request has one row under it:

| Request stage | Row text |
|---|---|
| searching, queued | `Media request queued for download: "<name>"` |
| backoff | `Waiting to process: "<name>"` |
| in progress | `Downloading: "<name>"` |
| retry (download or search) | `Failed, will retry: "<name>"` |
| failed | `Media request failed download: "<name>"`, or `Media request rejected: "<name>"` for a rejection |
| completed, discarded | blank: the row is emptied, not removed |

The banner reads `Processing "<input>"` until every request is attached, then adds
`C/T media requests processed successfully, F failed`, where `T` leaves out the discarded requests. When the bundle is finished
it begins `Completed processing of "<input>"`.

## Rows keep their place; pages do not

A row's `table_index` is fixed when the request is attached, and a finished row is **blanked, not deleted**, so every other
row keeps its index. That is what makes inline edits safe: an update targets one row of the table.

Pagination is the part that moves. Once every request is attached (`all_requests_added`), the table is split into pages
(`get_pages`) and each request is given its page and its row within the page. But a page break depends on the rows' text length,
and blanking a finished row shortens it, so the same rows fit in fewer pages as the bundle progresses. The renderer therefore
**recomputes each request's page position from the current layout** (`_refresh_request_positions`) whenever it rebuilds, and
`_edit_row_data` edits the live table first and the cached page only when the stored position still fits. A position from an
earlier render that no longer fits is skipped rather than trusted.

## How a bundle is created and finished

1. A play command makes the bundle on the broker with the user's input string.
2. The search pod expands the input and queues each track. Each track is attached to the bundle (`register_request`, under the
   bundle lock) as it arrives, and the bundle is re-rendered and sent.
3. When the search pod says how many tracks the input will have (`expected_total`), the broker finalizes the bundle once that many
   are attached (`finalize_if_complete`), so nobody has to be alive at the end to do it. A bundle with no expected total waits
   for an explicit finalize.
4. Lifecycle updates from the downloader and the search pod (`update_request_status`) move each request through its stages. A
   request that is `DISCARDED` or `FAILED` is dropped from the broker's registry, but the bundle keeps its synced copy, so the
   row still shows the final state.
5. The bundle is finished when every request is in a terminal stage after finalizing. The terminal summary is dispatched with a
   `delete_after` and **once** (`summary_dispatched`): sending it makes the dispatcher drop its tracking for the bundle, so a later
   render would otherwise post a second summary instead of editing the first.

If the play queue fills up, requests attached after that are discarded (`stopped`).

## Separate from messaging

The download, search and playback queues are not part of this: the downloader and search pods run their own Redis queues, and the
broker renders the guild's play-order message separately (`discord_broker/workers/play_order.py`). They only push updates that
change a bundle's rows.
