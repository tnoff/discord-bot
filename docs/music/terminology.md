# Music System Terminology

## Overview

This document defines all key components, types, and concepts used throughout the music system. Refer to this as a reference when reading other documentation.

## Core Components

### **`MusicPlayer`**
- Per-guild music player instance that manages playback
- Plays from the guild's queue, which the broker holds: it claims each track, heartbeats while it plays and reports how it ended
- Runs a background loop (`player_loop()`) that continuously plays queued tracks
- Handles voice connection, and track transitions
- One instance per Discord server (guild) that has active music playback
- Located in `discord_gateway/cogs/music_helpers/music_player.py`

### **`MediaRequest`**
- Represents a user's request to play a song
- Contains: search string, requester info, guild/channel IDs, search type
- Immutable - created once and passed through the system
- Has a unique UUID for tracking through the pipeline
- Can be linked to a bundle (see `BundleState`/`BundleRenderer` below) via `bundle_uuid`
- Tracks retry attempts via `retry_count` field (initialized to 0)
- Located in `discord_core/types/media_request.py`

### **`MediaDownload`**
- Represents a successfully downloaded audio file
- Contains: file path, metadata (title, uploader, duration), yt-dlp data
- Created after yt-dlp downloads complete
- Enqueued in the broker's guild queue for playback
- Deleted from disk after track finishes playing
- Located in `discord_core/types/media_download.py`

### **`BundleState` / `BundleRenderer`**
- Track progress for multi-track operations (playlists, albums); together
  replace what used to be one `MultiMediaRequestBundle` class
- `BundleState` (Pydantic) is all the data needed to recompute a bundle's
  Discord-message content — JSON-serialisable, persisted in Redis alongside
  the rest of the broker's registry
- `BundleRenderer` wraps a `BundleState` with a transient `DapperTable` for
  paginated "3/10 tracks processed" message updates; its methods match the
  old `MultiMediaRequestBundle`'s, since the split was meant to be mechanical
  for callers
- Maintains counters: total, completed, failed, discarded
- Has frozen pagination after `all_requests_added()` is called
- Located in `discord_broker/workers/media_bundle.py` — bundle state now
  lives in the broker pod, not the bot, since HA broker mode needs it
  persisted independently of any one bot process

### **`MessageDispatcher`**
- The sole worker of the standalone `discord-dispatcher` pod (not a cog) —
  owns one Redis-backed priority work queue per guild for all Discord API
  calls
- Routes messages to appropriate handlers (mutable vs immutable)
- Manages `MessageMutableBundle` instances for editable messages
- Handles single immutable messages (one-off notifications)
- Located in `discord_dispatcher/workers/message_dispatcher.py`; reached by
  every other pod over HTTP via `HttpDispatchClient`
  (`discord_core/clients/http_dispatch_client.py`)

### **`MessageMutableBundle`**
- Collection of related Discord messages that can be edited in-place
- Manages multiple `MessageContext` objects
- Implements smart diffing to minimize API calls (edits instead of delete+send)
- Supports "sticky" mode to keep messages at bottom of channel
- Located in `discord_dispatcher/workers/message_dispatcher.py`

### **`SearchClient`**
- Parses and resolves search inputs
- Handles Spotify URLs, YouTube URLs, and text searches
- Converts inputs to `SearchResult` objects
- Runs in the `discord-search` pod's input worker; the commands pod no longer expands anything, it posts a
  `SearchInputRequest` and the pod expands and queues each track (#1356)
- Delegates the Spotify/YouTube API calls to the `MediaSearchClient` it is built with
- Returns a `SearchCollection` of `SearchResult` for the tracks found
- Located in `discord_search/utils/search_client.py` (the commands pod keeps only `check_youtube_video`
  in `discord_commands/clients/search_client.py`)

### **Download pipeline**
- There is no single `DownloadClient` class any more — yt-dlp download logic
  lives in the standalone `discord-downloader` pod
  (`discord_downloader/interfaces/download_protocols.py`,
  `discord_downloader/workers/redis_download_worker.py`); the gateway holds
  only a thin HTTP client (`discord_core/clients/http_download_client.py`)
  that submits requests and polls for results
- Handles download errors and raises appropriate exceptions
- Distinguishes between retryable errors (timeouts, TLS issues) and permanent failures
- Raises `RetryableException` for transient network errors
- Processes audio files (normalization, silence removal if enabled)
- Creates `MediaDownload` objects from successful downloads

### **`VideoCacheClient`**
- DB catalog for the video cache; manages `VideoCache` records (metadata, play counts, eviction policy)
- Implements LRU (Least Recently Used) eviction by count and optional size limit, **per guild** (#1470): a `VideoCacheGuild` link records each guild's use of a shared `VideoCache` row, each guild's limits apply to its own links, and a row is flagged for deletion only once no guild links to it
- Tracks `storage_type` (`'s3'` or `'local'`) per cache entry so stale entries are detected if the storage backend changes
- On cache lookup: returns `None` and marks the entry for eviction if its `storage_type` doesn't match the current config
- On cache write: updates `base_path` and `storage_type` in-place if an existing entry was from a different storage backend
- All actual file operations (S3 download, local copy, delete) are handled by the broker (`RedisBroker`, `discord_broker/workers/redis_broker.py`), reached over HTTP via `HttpBrokerClient`
- Located in `discord_db/cogs/music_helpers/video_cache_client.py`

---

## Queue Types

### **`DistributedQueue`** — retired

No longer exists in production code; it survives only as a test double
(`testing/fakes/distributed_queue.py`). Download and YouTube Music search
queueing is now per-guild Redis work, implemented by
`discord_core/workers/redis_guild_queue.py` plus the pod-specific workers
(`AsyncioDownloadWorker`/`RedisDownloadWorker` in `discord_downloader`,
`AsyncioYoutubeMusicSearchWorker`/`RedisYoutubeMusicSearchWorker` in
`discord_search`) — the "Asyncio" variants are test doubles,
the "Redis" variants are what actually runs.

### **Standard `Queue`**
- Simple FIFO (First In, First Out) queue
- Single queue for all items
- Used for: the failure queue (`discord_core/utils/failure_queue.py`); the player's queue is the broker's, not this type
- Located in `discord_core/types/queue.py`

---

## Search Types

### **`SearchType.SPOTIFY`**
- Text search from Spotify that should be converted via YouTube Music API
- Example: "Artist - Song Name" extracted from Spotify album
- Requires YouTube Music search to find actual video URL

### **`SearchType.YOUTUBE`**
- Direct YouTube video URL
- Example: `https://youtube.com/watch?v=abc123`
- Can be downloaded immediately (after cache check)

### **`SearchType.DIRECT`**
- Direct media URL (non-YouTube)
- Example: SoundCloud link, direct MP3 URL
- Passed directly to yt-dlp for downloading

### **`SearchType.SEARCH`**
- Plain text search query
- Example: "never gonna give you up"
- Requires YouTube Music search to find video URL

### **`SearchType.YOUTUBE_PLAYLIST`**
- YouTube playlist URL
- Example: `https://youtube.com/playlist?list=xyz`
- Expanded into multiple individual video URLs

### **`SearchType.OTHER`**
- Catch-all for unrecognized search types
- Passed to yt-dlp to attempt download

---

## Lifecycle Stages

### **`MediaRequestLifecycleStage`**

Tracks progress of each `MediaRequest` through the system:

**`SEARCHING`**
- Initial search phase
- Request is being processed by search client
- YouTube Music API lookup may be in progress

**`QUEUED`**
- Added to download queue
- Waiting for download loop to process
- May wait for other guilds' downloads to complete

**`BACKOFF`**
- Waiting for YouTube rate limit cooldown
- Typically 30-40 seconds between downloads
- Prevents YouTube from blocking the bot

**`IN_PROGRESS`**
- Currently downloading via yt-dlp
- File is being downloaded and processed
- Audio normalization may be running (if enabled)

**`RETRY`**
- Download encountered a retryable error
- Request will be re-queued for another attempt
- Retry count is incremented and checked against the length of retry_cadence (attempts = entries + 1)
- Examples: network timeouts, TLS handshake failures

**`COMPLETED`**
- Successfully downloaded and added to player queue
- File ready for playback
- Row cleared from progress display

**`FAILED`**
- Download or processing failed permanently
- Includes error reason in message
- Does not block other tracks in bundle
- Occurs when non-retryable errors happen or max retries exceeded

**`DISCARDED`**
- Skipped for operational reasons
- Examples: queue full, player disconnected, shutdown called
- Not counted as failure

---

## Message Types

### **`MessageType.SINGLE_IMMUTABLE`**
- One-off messages sent once and optionally deleted after timeout
- Examples: error messages, command confirmations
- Not edited after sending
- Dispatched via `MessageDispatcher.send_message()`/`delete_message()`, enqueued under the `send:`/`delete:` member-key prefixes (there is no separate `single_immutable_queue` — see [Message dispatcher](../message_dispatcher.md#work-item-types))

### **`MessageType.MULTIPLE_MUTABLE`**
- Bundles of messages that update in-place via edits
- Examples: download progress, play queue display
- Efficiently edited instead of deleted and resent
- Managed by `MessageMutableBundle`

---

## Background Loops

There is no single-process "Send Messages Loop" any more — dispatch is HTTP
to the `discord-dispatcher` pod (see [Message dispatcher](../message_dispatcher.md)).
Download and YouTube Music search each run as their own loop too, but in
their own pods (`discord-downloader`, `discord-search`), not the gateway.
The loops that actually run inside the gateway (`discord_gateway/cogs/music.py`)
today:

### **Cleanup Players Loop** (`cleanup_players`)
- **Purpose**: Disconnect from empty voice channels
- **Processes**: Checks all active players

### **Download Result Worker** (`DownloadResultWorker`, broker pod)
- **Purpose**: Take completed downloads from the broker's result list and hand them to the guild's play queue (or the playlist, or a failure report), then wake the gateway's player with an intent
- **Processes**: Results claimed from the list with `LMOVE` and acknowledged after the hand-off; runs in `discord_broker/workers/download_result_worker.py`

### **Search Track Worker** (`SearchTrackWorker`, search pod)
- **Purpose**: Cache-check each track of a `!play` input, including those the YouTube Music search has resolved, and submit the downloads
- **Processes**: Tracks claimed by lease from the search pod's track queue; runs in `discord_search/workers/search_track_worker.py`

### **History Worker** (`HistoryWorker`, broker pod)
- **Purpose**: Record playback history/analytics to the `discord-db` pod after each track plays out — this replaced the gateway's `post_play_processing` loop when the player queue moved into the broker
- **Processes**: play records the broker's `finish_track` pushes onto the `history_events` list (skipped tracks are never recorded)

See the [background documentation](./background.md) for detailed explanation of background loops.


## Common Abbreviations

- **ctx**: Discord Context (contains guild, channel, author info)
- **yt-dlp**: YouTube Download Python library (successor to youtube-dl)
- **UUID**: Universally Unique Identifier (for tracking requests)
- **LRU**: Least Recently Used (cache eviction strategy)
- **FIFO**: First In, First Out (queue ordering)
- **API**: Application Programming Interface (Spotify, YouTube, etc.)
- **S3**: Amazon Simple Storage Service (object storage)
- **FFmpeg**: Audio/video processing library
