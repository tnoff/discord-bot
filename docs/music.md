# Music Cog

Play audio from internet videos in voice chat. The bot can be called to join voice chat, and videos can be requested to be downloaded, processed, and played in the voice chat. Video audio will play one at a time and can be added to a queue to be played after the current video audio is played or skipped.

The bot is designed to be able to run on multiple servers at the same time.

## Inputs

Potential input includes
- A string that will be searched in Youtube Music and download the first result
- A direct Youtube link that will be downloaded
- A Spotify playlist or album (if Spotify credentials are given in the config)
- A Youtube playlist (if Youtube credentials are given in the config)

## Basic Usage

Once joined to a voice chat channel, call `!join` or `!awaken` to have the bot join the same voice channel you are in. Then enter `!play` with the input of the video you would like to listen to.

![](./images/basic_play.png)

If multiple videos are requested, they will be downloaded and placed into the queue, which will be posted to the channel.

![](./images/queue.png)

There is some logic to ensure that the queue messages are the most recent messages shown in the channel, for readability.

## Basic Functions

Other basic functions of music playing include

Skipping a video

```
!skip
```

Remove video from the queue
```
!remove <queue-position>
```

Bump video to the top of the queue

```
!bump <queue-position>
```

Stop the bot from playing audio and delete the queue

```
!stop
```

Show history of videos played by the bot (kept by the broker, so it survives a restart)

```
!history
```


If you would like to move the queue messages to a different channel, call `!move-messages` from the channel you'd like to move the messages to.

## Playlist Functions

Every `!playlist` command is forwarded to the `discord-commands` pod (`general.commands_http_url`), which reads `music.playlist.server_playlist_max_size` and `music.general.message_delete_after` from its own config and reaches the player through the broker.

If database creds are given to the bot, playlists can be created and updated to the server. This will allow you to save lists of videos to be played within the server. By default, a "history" playlist is created which adds previously played videos from the server. Anyone can queue these videos up in the server using:

```
!playlist queue 0
```

To list the current playlists

```
!playlist list
```

To create a custom playlist use:

```
!playlist create <name>
```

To add a specific video to a playlist:

```
!playlist item-add <playlist id> <video input>
```

To show the videos saved to a playlist

```
!playlist show
```

To queue up all vidoes in a playlist

```
!playlist queue <playlist id>
```

These can also be shuffled

```
!playlist queue <playlist id> shuffle
```


### Advance Playlist Features


To save all videos currently in the queue to a playlist

```
!playlist save-queue <playlist name>
```

To save all videos currently in the history to a playlist

```
!playlist save-history <playlist name>
```

To merge two playlists

```
!playlist merge <playlist one id> <playlist two id>
```

Remove an item from a playlist

```
!playlist item-remove <playlist id> <item id>
```

## Spotify Enablement

You can pass [Spotify API](https://developer.spotify.com/) credentials to the config to allow for Spotify playlists and albums to be given as input. This will request the track information from Spotify, then the bot will run a search for "`<artist name>` `<song name>`", and download the first result.

You can pass the Spotify credentials into the config:

```
music:
  download:
    spotify_credentials:
      client_id: secret-spotify-client
      client_secret: secret-spotify-client-secret
```

## Youtube Playlist Enablement

You can pass [Youtube API Key](https://developers.google.com/Youtube/v3/getting-started) credentials to the config to allow for Youtube playlists to be given as input. This will request all of the video Ids in the playlist and download all of them to the queue.

You can pass Youtube API credentials into the config:

```
music:
  download:
    youtube_api_key: secret-youtube-api-key
```

## Multi Video Input Shuffles

Note that with either Spotify playlists/albums or Youtube playlist input, you can pass `shuffle` to the play input to have the videos shuffled.

```
!play <spotify-playlist-link/youtube-playlist-link> shuffle
```

## Under the Hood

`ffmpeg` must be installed on the bot host. It is used during audio processing after download.

All videos are downloaded by the bot via [yt-dlp](https://github.com/yt-dlp/yt-dlp). The video audio is then left on disk and deleted after the video is played. You can specify what directory the videos are downloaded to in the config:

```
music:
  download:
    download_dir_path: /tmp/discord
```

Specifically when videos are downloaded, they go to the base directory of the download dir. A subdirectory is then created matching the server id, and a symlink is created between the video file and the server subdirectory, with the symlink endpoint given a random UUID. When a video is deleted, the symlink is deleted, and when the bot has not actively being used in any server, the download directory is cleared.

This is to ensure:
- A video can be played within a queue multiple times, and deleting it when the first iteration is over does not delete all files for the same video
- If the same video is downloaded by multiple servers, there is not contention over which player uses which file

### Audio Processing

After download, each file is converted to raw PCM (16-bit little-endian stereo 48 kHz). The converted `.pcm` file replaces the original download before playback begins.

#### Audio quality

Audio is already pulled at maximum quality and there is nothing to tune for it. The download uses yt-dlp's `format: bestaudio/best` selector, which fetches the single highest-quality audio stream available, and that stream is then converted straight to lossless raw PCM (above) for playback. No lossy re-encode happens anywhere in this path.

Note that yt-dlp's `--audio-quality` flag (its `FFmpegExtractAudio` postprocessor `preferredquality`) does **not** apply here and is intentionally not set. That flag only controls the VBR quality of a *lossy* re-encode performed when yt-dlp extracts audio to a compressed codec (mp3, etc.) via `-x`. Because the bot keeps the best source stream untouched and converts to uncompressed PCM itself, adding an `FFmpegExtractAudio` postprocessor via [`extra_ytdlp_options`](#extra-yt-dlp-options) would insert a lossy transcode *before* the PCM step — lowering quality and adding CPU, not improving anything. Leave it unset to keep audio at its best.

There is no reference checksum for a download, so integrity is checked on the decoded result instead. The conversion to PCM fails (and the request is retried) when ffmpeg cannot open the file, when the output is empty or not a whole number of stereo frames, or when the decoded length falls short of the `duration` yt-dlp reported by more than the larger of 3 seconds and 5% of the track. The last check catches a truncated download that still decodes cleanly; the source file is deleted when it trips so the retry downloads afresh. It is skipped when yt-dlp reports no duration (live streams). That check cannot see a lost fragment of a few seconds, so the downloader also watches yt-dlp's own log for fragments it skipped: yt-dlp skips a fragment of an HLS/DASH download that it cannot fetch and still reports success, and when it does the download is discarded and retried on another exit instead (reported as `fragment N not found, unable to continue`). The one skip that is accepted is the final fragment of an HLS stream when yt-dlp reports `Did not get any data blocks` for it: YouTube's HLS manifests (format 96, the fallback when its SABR experiment removes a client's https formats) can end with a 0-byte segment, and yt-dlp's maintainers say nothing is missing in that case ([yt-dlp#14997](https://github.com/yt-dlp/yt-dlp/issues/14997)). Set `skip_unavailable_fragments: false` under [`extra_ytdlp_options`](#extra-yt-dlp-options) to make yt-dlp itself fail on any skipped fragment, the empty final one included. The format `bestaudio/best` actually chose (`format_id`, `acodec`, `abr`, `ext`, `protocol`) is logged for each download and set as `download.format.*` attributes on the `create_source` span, which is how to find downloads that fell back to a low-bitrate stream.

Audio normalization (EBU R128 loudness via ffmpeg's `loudnorm` filter) is available but disabled by default due to processing time. Enable it with:

```yaml
music:
  download:
    normalize_audio: true
```

Playback uses `discord.PCMAudio`, which reads the pre-converted file directly with no subprocess. The alternative, `discord.FFmpegPCMAudio`, keeps an FFmpeg subprocess alive for the entire duration of playback — one per active player. Converting ahead of time on the download side eliminates that per-player FFmpeg overhead entirely.

The tradeoff is disk space: raw PCM is roughly 11 MB/min versus ~1 MB/min for a compressed format. For short-lived playback files this is acceptable, but worth keeping in mind if cache retention is long.

The converted PCM files are written to a per-guild subdirectory under the player working directory. By default this is a temporary directory that is cleaned up automatically on shutdown. If you are running on a host with a dedicated volume for bot storage (e.g. a Docker volume or separate disk mount), you can pin it to a specific path:

```
music:
  player:
    player_dir_path: /data/discord-bot/players
```

When `player_dir_path` is set, the directory is created on startup if it does not exist. On shutdown, per-guild subdirectories are still removed as players disconnect, but the root directory itself is left in place so it survives restarts.

Do to disk limitation you may wish to limit the queue size, max length of a video that can be played, max playlist size that can be used.

```
music:
  player:
    queue_max_size: 256
  playlist:
    server_playlist_max: 64
  download:
    max_song_length: 3600 # In seconds
```


### Caching

You can enable caching so that videos are not deleted automatically when all players are stopped on the server. The bot then has logic to use the previous download when the same video is then downloaded again. There can be a max cache number given that limits the number of videos downloaded at a time, which older/less played videos will be deleted.

Caching requires `storage` to be configured (see [Backup Storage](#backup-storage) below). `enable_cache_files: true` without a `storage` block is a configuration error.

```
music:
  download:
    cache:
      enable_cache_files: true
    storage:
      bucket_name: my-music-bucket
```

The videos downloaded will be stored in a `VideoCache` table within the database. The database will also store the relevant video metadata (such as title and duration) used by the bot later. The video is identified by the full URL of the download, and should be used with all extractors.

You can configure how many cached videos are stored on disk, with the video last used (sometimes called "iterated") being deleted first.

Both limits below apply **per guild** (#1470). A video is stored once however many guilds play it, but each guild is charged for the videos it has used, so a guild that plays a lot only pushes out its own entries, never another guild's. A stored video is deleted once no guild has it within its limits. This means the cache as a whole can hold up to the limit times the number of guilds (less, where guilds share videos). Entries cataloged before this change belong to no guild: a guild adopts one the next time it plays it, and the rest age out under the limits applied across all of them.

```
music:
  download:
    cache:
      max_cache_files: 2048
```

You can also set a total disk size budget (in megabytes). When a guild's entries exceed this size, its oldest are evicted first until it is within budget. A video shared with another guild counts toward each guild's budget.

```
music:
  download:
    cache:
      max_cache_size_mb: 10240
```

Both limits can be used together; each evicts independently and the effects compose.

#### Flushing the cache

To empty the cache by hand (for example after a bad download was cached), run the broker with `--flush-cache` inside the running broker pod:

```
kubectl exec -it -n discord deploy/discord-broker -- discord-broker /opt/discord/cnf/discord.cnf --flush-cache
```

It prints the entry count and asks before deleting; `--yes` skips the prompt. The S3 object and the catalog row go for every entry that no queue, bundle or player holds. Entries still in use are kept, so nothing queued or playing loses its file. They are flagged for deletion and the regular cleanup removes them once they are free.

Do not empty the bucket by hand. The catalog rows would still count as cache hits and point at objects that no longer exist, and queued tracks use the same `cache/` keys.

Here is a diagram of how the layers of caching interact with each other:


### Extra YT-DLP Options

You can pass in extra options for the [yt-dlp](https://github.com/yt-dlp/yt-dlp/) client. These should be inputted as a dictionary/hash and will be passed in to the YTDLP client when the download client is created.

```
music:
  download:
    extra_ytdlp_options:
      proxy: http://localhost:8888
```

### Egress Exit Attribution

When downloads egress through a VPN/proxy (see [Extra YT-DLP Options](#extra-yt-dlp-options)), a flagged or throttled exit IP looks the same as any other download failure. Enabling an **egress probe** attributes each download to the exit it actually left from, so a bad exit is identifiable and can be pruned.

`egress_probe` selects a probe by name. It is **off by default** — when unset, exit attribution reads `unknown` and nothing extra is polled. When set, the probe polls an IP-reporting endpoint **through the same proxy** yt-dlp uses (on a slow interval, so it never adds meaningful load) and caches the live exit. Supported values:

| Value | Provider | Endpoint |
| --- | --- | --- |
| `mullvad` | Mullvad VPN | `am.i.mullvad.net/json` |

```
music:
  download:
    egress_probe: mullvad
    extra_ytdlp_options:
      proxy: http://localhost:8888
```

When enabled, the live exit is attached to observability — deliberately **not** as a high-cardinality metric label:

- the `downloader.create_source` span gets `egress.hostname` / `egress.ip` attributes
- each YouTube download failure logs `Download failure (<type>) attributed to egress exit <hostname>`

Aggregate failure alerting stays on the existing `download_failure_count` metric; the per-exit breakdown is a trace/log drill-down. The probe runs in the standalone [HA downloader](architecture.md) process, which owns the proxy. An unknown `egress_probe` value fails at startup rather than silently disabling attribution. Add a new provider by subclassing `ExitProbe` in `discord_downloader/utils/integrations/egress_probe.py` and registering it in `EXIT_PROBE_TYPES`.

### Egress Modes

> ℹ️ **`mullvad-socks5` is complete, behind a flag, and gated on a deployment step.** `egress_mode` defaults to `http-proxy` (the model everything above describes) — no behavior change until a config opts in. The pool mode is fully implemented and validated: per-download exit selection, per-exit backoff + attribution, N-task concurrency, and per-request scratch isolation. Enabling it in **prod** additionally requires the downloader pod to run gluetun as an in-pod sidecar, so it sits inside the tunnel to reach the SOCKS5 exits — until that cutover lands, keep `http-proxy` in prod. Tracked in the exit-server attribution project.

`music.download.egress_mode` selects how a download leaves the network:

| Value | Behavior |
| --- | --- |
| `http-proxy` (default) | Every download goes through one fixed HTTP proxy — a **single shared** VPN exit IP. One flagged exit fails everything until it's manually rotated. |
| `mullvad-socks5` | Each download leaves through a **different** Mullvad exit, chosen per-download via that server's SOCKS5 proxy. A flagged exit only affects the downloads on it and is dropped from rotation in-app. The downloader must itself sit inside the tunnel (an in-pod gluetun sidecar) to reach those relays. |
| `cluster-socks5` | Same per-download exit leasing, but the tunnel lives in a separate in-cluster proxy (the `discord-vpn` pod) that exposes **one port per exit**. The downloader needs no tunnel: each exit maps to `socks5h://<host>:<port>`, and the proxy forwards that port to the exit's Mullvad SOCKS5 relay. |

`music.download.egress_exits` is the list of Mullvad WireGuard server names a pool mode rotates through (unused by `http-proxy`). An empty list, or an unknown `egress_mode`, fails loudly at startup.

```yaml
music:
  download:
    egress_mode: mullvad-socks5
    egress_exits:
      - us-lax-wg-001
      - us-nyc-wg-301
      - us-sea-wg-001
```

`cluster-socks5` additionally takes `music.download.egress_proxy`: the proxy's `host` and an `exit_ports` map from every exit in `egress_exits` to its port. yt-dlp takes a single proxy per client and cannot chain, so the exit-to-relay hop is the proxy's job, not the resolver's. A missing `host`, an empty map, or an exit with no port fails at startup. If the proxy itself cannot be reached (a refused or unresolvable connect, which is what a `discord-vpn` roll looks like), the download comes back as `NO_EXIT_AVAILABLE`: it is requeued without consuming a retry, and the leased exit's failure count and backoff window are left alone, since the exit was never reached. Timeouts are not matched and keep the normal retry path.

```yaml
music:
  download:
    egress_mode: cluster-socks5
    egress_exits: [us-lax-wg-001, us-nyc-wg-301]
    egress_proxy:
      host: discord-vpn
      exit_ports:
        us-lax-wg-001: 10001
        us-nyc-wg-301: 10002
```

#### `http-proxy` — one shared exit (today)

All yt-dlp traffic goes through a single gluetun HTTP proxy, so every download shares one exit IP. When YouTube flags that IP, *all* downloads fail until the exit is rotated.

```mermaid
flowchart LR
    dl["downloader<br/>(yt-dlp)"] -->|"HTTP proxy :8888"| gluetun["gluetun<br/>1 WireGuard tunnel"]
    gluetun --> exit(["single exit IP"])
    exit --> yt["googlevideo / YouTube"]
```

#### `mullvad-socks5` — a different exit per download

Every Mullvad WireGuard server also runs a **SOCKS5 proxy reachable through the tunnel**. So with a **single WireGuard key** the downloader holds one tunnel to an *entry* server, and routes each download through a *different* **exit** server's SOCKS5 (`socks5h://<server>-wg-socks5-<n>.relays.mullvad.net:1080`). The key scales with downloader **pods, not exits** — one pod reaches the whole pool.

```mermaid
flowchart LR
    subgraph pod["downloader pod · 1 WireGuard key"]
        d1["download 1"]
        d2["download 2"]
        d3["download 3"]
        gluetun["gluetun<br/>tunnel to ENTRY server"]
        d1 -.->|socks5h to exit A| gluetun
        d2 -.->|socks5h to exit B| gluetun
        d3 -.->|socks5h to exit C| gluetun
    end
    gluetun ==>|one encrypted tunnel| entry["Mullvad ENTRY server"]
    entry --> exA(["exit A"]) --> yt["googlevideo"]
    entry --> exB(["exit B"]) --> yt
    entry --> exC(["exit C"]) --> yt
```

The **entry** server (the tunnel endpoint, from `egress_exits` / gluetun's `SERVER_HOSTNAMES`) is separate from the **exit** each download picks. One tunnel carries every download; the exit — and therefore the IP YouTube sees — is chosen per download.

Per download, the worker leases a free, healthy exit, builds (or reuses) a yt-dlp client pinned to that exit's SOCKS5, downloads, and returns the exit to the pool:

```mermaid
sequenceDiagram
    participant W as download task
    participant Pool as ExitPool
    participant Clients as ExitClients
    participant MV as Mullvad (via tunnel)
    W->>Pool: lease() — a free, non-backed-off exit
    Pool-->>W: us-nyc-wg-301
    W->>Clients: for_exit("us-nyc-wg-301")
    Clients-->>W: yt-dlp client<br/>proxy = socks5h://us-nyc-wg-socks5-301…:1080
    W->>MV: extract_info() through that exit's SOCKS5
    MV-->>W: media (egress IP = us-nyc-wg-301)
    W->>Pool: release("us-nyc-wg-301")
```

Providers are pluggable: `egress_mode` names a resolver in `EXIT_PROXY_RESOLVERS` (`discord_downloader/utils/integrations/egress_pool.py`) that maps an exit name to its proxy URL. `mullvad-socks5` is the first; add another VPN/proxy by subclassing `ExitProxyResolver`.

### YTDLP Wait Time

Add a minimum wait time being youtube extractor downloads with yt-dlp, along with a "variance" of random time to add in between. The variance is to make the traffic look more natural.

`youtube_wait_period_minimum` sets the minimum wait time, with `youtube_wait_period_max_variance` sets the variance. These are both in seconds.

The bot will then calculate:

```
min-wait-time + (random(1, max-variance))
```

The config should look like:

```
music:
  download:
    youtube_wait_period_minimum: 60
    youtube_wait_period_max_variance: 15
```

#### Parking a failed exit

In `mullvad-socks5` pool mode a failed download backs its exit off for `2**n` wait periods (n is that exit's failures in the last 10 minutes). An exit is usually flagged for a stretch, failing every video and then passing every video, so that backoff can bring a flagged exit back sooner than it recovers. `youtube_failure_park_seconds` sets a floor under it: after any failure the exit sits out at least that many seconds. The longer of the two wins. A success is unchanged (one wait period). Default `0`, which keeps only the exponential backoff.

```
music:
  download:
    youtube_failure_park_seconds: 1200
```

Parking shrinks the pool by about `failure rate x downloads per second x park seconds` exits at steady state, so keep it well under what the pool can spare.

Measured on 2026-12-17 (pool of 176 exits, about 7 downloads a minute), time from a request's first attempt to its successful download went from a mean of 98 s (p90 308 s, 44% of requests needing a retry) in the 18 minutes before parking was live to a mean of 37 to 43 s (p90 46 to 123 s, 19 to 30% needing a retry) in the three windows after, with `youtube_failure_park_seconds: 1200`. It is a before/after comparison, not a controlled one, but it was the largest change seen of anything tried.

### Download Concurrency

Downloads run in the standalone downloader pod, so concurrency is the pod's
setting: `music.download.worker_count` (default `1`) sets how many concurrent
download drivers it runs. In `mullvad-socks5` pool mode it's capped at the number
of `egress_exits`, so no driver is permanently starved of an exit.

(`max_concurrent_downloads` sized the *bot's* in-process download loops and is
gone with them — see `projects/discord-bot-ha-only` in the docs repo.)

Only raise it above `1` when downloads egress over **distinct source IPs**. yt-dlp/YouTube rate-limits per source IP, so running multiple concurrent downloads behind a single egress IP (a shared VPN — i.e. `http-proxy` mode) gets throttled or flagged quickly. `mullvad-socks5` mode is exactly the case that makes concurrency safe: each concurrent download leases a **different exit IP** and each exit self-paces via its own per-exit backoff window.

```
music:
  download:
    worker_count: 1              # standalone downloader pod; Default: 1
```

#### Pausing between downloads

`music.download.download_pause_seconds: [min, max]` makes a driver sit out a random number of seconds in that range after each download it attempts (success or failure), before it takes the next item. The default is no pause. `music.download.download_pause_drivers: N` limits the pause to the first `N` drivers, so one driver can be paced while another is not and the two compared in the same window. Every attempt logs `Download attempt finished :: driver=<n> outcome=<...> pause=<s>s`, which is what the comparison reads. The pause ends early at shutdown.

Result of the 2026-12-17 comparison (246 attempts over three windows): the paused driver failed 35 of 92 attempts (38%) and the unpaused driver 53 of 154 (34%), so the pause did not help, and it adds idle time to every download on the driver that has it. It is left in the code for future comparisons; leave `download_pause_seconds` unset in normal use.

```
music:
  download:
    download_pause_seconds: [5, 15]
    download_pause_drivers: 1    # only driver 0 pauses; omit to pause every driver
```

### Download Retry Logic

The bot includes automatic retry logic for transient download failures. When certain temporary errors occur (such as network timeouts or TLS handshake failures), the bot will automatically retry the download up to a configurable number of times before marking it as failed.

By default a download gets 3 attempts: the first, then two retries. Both the number of retries and the wait before each are set by one list, `retry_cadence`, the seconds to hold a failed request off before each retry:

```
music:
  download:
    retry_cadence: [30, 60]  # Default: 2 retries, after 30 s and then 60 s
```

In an HA split deployment `retry_cadence` belongs to the **downloader** pod's config, which
owns the retry budget and enforces it. The equivalent for searches,
`max_youtube_music_search_retries`, belongs to the search pod. The broker does not read either.

**Retryable Errors**:
- Network timeouts (`Read timed out.`)
- TLS protocol errors (`tlsv1 alert protocol version`)

When a retryable error occurs:
1. The retry count for the media request is incremented
2. If retries remain (the request has had fewer attempts than `retry_cadence` has entries plus one), the request is re-queued
3. The channel's request table shows `Failed, will retry: "<track name>"`. The error itself is not
   posted while retries remain; it is on the span and in the downloader logs
   (`download.error_classified` says whether the downloader recognised it)
4. The request is processed again from the download queue
5. If all retries are exhausted, the request is marked as permanently failed and the failure
   summary reports `Download failed after N attempts:` followed by the last error in a code
   block (so yt-dlp's help links do not unfurl), normalised and capped at 500 characters

Step 2 holds the request off the queue for the next entry of `retry_cadence` before it becomes eligible again. The list's length plus one is the number of attempts, so `[0, 0, 0, 2, 4, 8, 16, 32, 64, 128]` is three retries that go straight back on the queue, then waits that double, and 11 attempts in all, 254 seconds of waiting at most. A `0` requeues at once, and `[]` means no retries. Every entry must be a non-negative whole number of seconds, or the downloader refuses to start.

| `retry_cadence` | Attempts | Waits before giving up (s) |
|---|---|---|
| `[30, 60]` (default) | 3 | 90 |
| `[5, 10, 20, 40, 80, 160]` (prod 2026-12-17 to 18, as `retry_backoff_seconds_minimum: 5` and `max_download_retries: 7`) | 7 | 315 |
| `[0, 0, 0, 2, 4, 8, 16, 32, 64, 128]` | 11 | 254 |

The old keys `max_download_retries` and `retry_backoff_seconds_minimum` are gone: they are ignored, and the downloader logs a warning at startup if a config still has either. Note that `max_download_retries: N` was always N *attempts*, so it only ever used N-1 of its waits; the last step of the old doubling ladder never ran.

Two things pull in opposite directions. In pool mode every retry leases a *different* exit, and a
failed attempt returns in a couple of seconds, so a long first wait mostly delays a request that
would likely succeed on the next exit; on 2026-12-17 a 30 second minimum made the 31% of requests
that needed a retry take a median 82 seconds to finish (p90 123 seconds), against about 18 seconds
for one that succeeded first time, and the chance that a retry succeeded was about 54% whether it had
waited 30 seconds or 240. A long total wait, on the other hand, is what lets a request outlast a bad
YouTube stretch instead of exhausting its retries inside it. In the worst stretch seen (73% of
attempts failing, around 10 pm Pacific on 2026-12-17) a request needed 7 attempts, the last of its
budget. A short or zero first few waits with a longer tail keeps the common case fast and still gives a
bad stretch some room. The number to watch is the time from a request's first attempt to its successful
download, and the share of requests that still end in `Download failed after N attempts`.

This is a **per-request** wait, distinct from the per-exit windows that
`youtube_wait_period_minimum` controls. In pool (`egress_mode`) deployments a
retry that goes straight back on the queue simply leases the next free exit, so
the per-exit backoff paces a single request not at all — and because every lease
locks its exit for `youtube_wait_period_minimum` whether it succeeds or fails,
instant retries consume the pool's throughput ceiling on attempts that cannot
succeed while a failure wave is in progress. Requests waiting out a hold-off
still count toward the guild's queue size and are dropped by a queue clear.
DIRECT (non-YouTube) requests are exempt and retry immediately, as they bypass
backoff everywhere else.

This feature helps handle temporary network issues without requiring manual intervention, improving the reliability of playlist and album downloads.

The bot also includes an **adaptive backoff system** that automatically increases wait times when failures occur frequently. See [Retry Backoff System](./music/retry_backoff.md) for detailed explanation of the simple counting-based algorithm and configuration options.

### Download Tuning Reference

Every `music.download` key that paces or spreads downloads, in one place. Defaults are the code's; the last column is what prod ran on 2026-12-17 and why (see the sections above for the detail).

| Key | Default | What it does | Prod (2026-12-17) |
| --- | --- | --- | --- |
| `egress_mode` | `http-proxy` | How a download leaves the network: one shared proxy, or a different Mullvad exit per download (`mullvad-socks5`, `cluster-socks5`). | `cluster-socks5` |
| `egress_exits` | none | The exit servers a pool mode rotates through. The pool is walked city by city in a shuffled order that is re-shuffled on every pass, so consecutive downloads do not follow a fixed order (not configurable). | 176 US exits |
| `egress_proxy` | none | `cluster-socks5` only: the proxy `host` and an `exit_ports` map from each exit to its port. | `discord-vpn` |
| `egress_probe` | off | `http-proxy` mode only (ignored in the pool modes, which attribute from the leased exit): polls the live exit IP through the same proxy, for exit attribution (see Egress Exit Attribution). | not set |
| `youtube_wait_period_minimum` | `30` | Seconds an exit is not leased again after a lease. A failure stamps it for `2**n` of this (n is the exit's failures in the last 10 minutes). A downloader restart also waits one window before its first YouTube download. | `300` |
| `youtube_wait_period_max_variance` | `10` | Random 1 to N seconds added to every window, so the spacing is not uniform. | `15` |
| `youtube_failure_park_seconds` | `0` | Floor on how long a failed exit sits out. The longer of this and the `2**n` backoff wins. | `1200`: the largest improvement measured |
| `youtube_egress_key` | `default` | Bucket for the shared wait and failure keys in `http-proxy` mode. | unused |
| `retry_cadence` | `[30, 60]` | Seconds a failed request is held off before each retry; the length plus one is the attempts. `0` retries at once, `[]` never retries. Each retry leases a different exit. Direct (non-YouTube) requests never wait. Replaces `max_download_retries` and `retry_backoff_seconds_minimum`. | `[5, 10, 20, 40, 80, 160]` (7 attempts, set as the old keys): the old 30 s first wait made retried requests take a median 82 s |
| `worker_count` | `1` | Concurrent download drivers. In pool mode capped at the number of exits. | `2` |
| `download_pause_seconds` | unset | `[min, max]` random seconds a driver sits out after each attempt. | unset: no benefit measured |
| `download_pause_drivers` | all | Limits the pause to the first N drivers, for comparing paced against unpaced. | unset |
| `egress_ejection.enforce` | `[]` (dry run) | Which exit ejections are real: `dead` (no successes and repeated unreachable or failed-probe signals) and `flagged` (a failure rate far above the pool's). An ejected exit sits out its next 100 downloads, then 300, then 1000 on repeats. | `[dead]`. `flagged` is left off because parking covers it per exit. City-level ejection was removed. |
| `egress_ejection.*` thresholds | `exit_attempts` 10, `pool_attempts` 100, `dead_min_signals` 3, `flagged_min_attempts` 5, `flagged_min_rate` 0.8, `flagged_margin` 0.3, `pool_failing_rate` 0.5, `max_ejected_fraction` 0.25 | What the `--egress-sweep` job judges by. Nothing is ejected while the pool as a whole fails at `pool_failing_rate`, and at most `max_ejected_fraction` of the pool is out at once. | defaults |
| `egress_report` | `failure_threshold` 0.2, `min_attempts` 50 | The daily per-exit and per-city report. | defaults |
| `shutdown_drain_seconds` | `240` | How long a stopping downloader lets in-flight downloads finish. | default |

What the 2026-12-17 tuning showed, to save repeating it:

- Whether an exit is clean or flagged lasts for a stretch of minutes to an hour and is per exit, not per video: the same videos pass through one exit and are bot-checked through the next. Cities still differ (an atlanta exit was far more likely to be flagged than a san jose one), but exits within a city differ too, so judge exits one by one.
- A per-attempt failure rate of about 30 to 40% is normal for this pool. Retries on a fresh exit turn it into about 1% of requests failing for good, so the number to watch is the time from a request's first attempt to its successful download, not the per-attempt rate.
- Things that helped: shuffling the rotation (fewer long runs of failures), parking failed exits, taking dead relays out of the pool, and a short first retry. Things that did not: a PO-token provider (the bot check fires before any token is asked for), non-US exits (worse on videos the US exits serve), and pausing between downloads.

### Youtube Music Search

The bot searches Youtube Music for generic string inputs, filtering by songs. This is to get the best quality of upload possible and ensures every queued item has a canonical video ID before downloading. This is done via the [ytmusicapi package](https://github.com/sigma67/ytmusicapi).

### Backup Storage

Add S3 storage to upload downloaded files to object storage. When enabled, files are stored in S3 rather than kept on local disk long-term — the local copy is only staged briefly while the player is using it.

```
music:
  download:
    storage:
      bucket_name: my-music-bucket
```

No credentials go in the bot config. The S3 client ([s3-client](https://github.com/tnoff/s3-client)) reads them from the environment, under the same names the AWS SDKs use:

| Variable | Meaning |
|---|---|
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Static keys (required). On Oracle Object Storage, a Customer Secret Key. |
| `AWS_SHARED_CREDENTIALS_FILE`, `AWS_PROFILE` | Optional. Where to read the keys when the two variables above are unset: that file (default `~/.aws/credentials`), section `AWS_PROFILE` (default `default`), keys `aws_access_key_id`, `aws_secret_access_key` and optionally `aws_session_token`. The pods use this with a mounted file. |
| `AWS_SESSION_TOKEN` | Optional, for temporary credentials. |
| `AWS_REGION` (or `AWS_DEFAULT_REGION`) | Signing region; defaults to `us-east-1`. On Oracle, the region identifier, e.g. `us-ashburn-1`. |
| `AWS_ENDPOINT_URL_S3` (or `AWS_ENDPOINT_URL`) | Endpoint for an S3-compatible store, e.g. `https://<namespace>.compat.objectstorage.us-ashburn-1.oraclecloud.com`. Unset, AWS's regional endpoint. |
| `AWS_MAX_ATTEMPTS` | Optional. Attempts per request, the first included; default `5`, and `1` turns retries off. |
| `S3_CONNECT_TIMEOUT`, `S3_READ_TIMEOUT` | Optional. Seconds; default `10` and `300`. |
| `S3_RETRY_BACKOFF` | Optional. Seconds before the first retry, doubling after; default `0.5`. |

Requests use path-style addressing (`<endpoint>/<bucket>/<key>`) and are signed with AWS Signature Version 4. There is no instance-role lookup, and `~/.aws/config` is not read: region and endpoint come from the variables above. The keys come from the environment first, then the credentials file. Connection errors, throttling (429) and 5xx responses are retried with backoff. A tunable that is not a number, or is below its minimum, fails the call with an `ObjectStorageException` naming the variable.

You can also configure how many songs are pre-staged from S3 to local disk ahead of the player (the prefetch window). Prefetching runs as a background task during playback, so up to N upcoming songs are already on disk by the time each one starts — eliminating S3 download latency between tracks. Set to `0` to disable prefetching entirely.

```
music:
  download:
    storage:
      bucket_name: my-music-bucket
      prefetch_limit: 5  # default: 5; 0 = fully lazy
```

#### Object integrity

The uploads send the object's MD5 (`Content-MD5`), so S3 refuses an upload whose bytes do not match, and `get_file_async` compares the download with the object's ETag. The ETag check only logs a warning, and it is skipped for multipart ETags.

A key can also name its content: `key_with_digest` turns `queue/a.pcm` into `queue/a.sha256-<digest>.pcm`, where the digest is the first 32 hex characters of the file's SHA-256. an upload then refuses a file that does not hash to that digest, and `get_file_async` raises `ObjectDigestMismatch` (an `ObjectStorageException`) rather than write bytes that do not, so a corrupt or truncated object fails the fetch wherever it is read (the gateway's playback and prefetch, the broker's copy into the cache). The digest lives in the key, which is all the broker registry, the cache catalog and the HTTP seam carry, so it needs no field of its own. The downloader embeds the digest in every key it uploads (`queue/<file>.sha256-<digest>.pcm`, or `cache/…` without a cache bucket), so each song is checked on every later read. Objects uploaded before that carry no digest and are not checked.

A cached (`cache/`) object that fails the check would fail every replay, so the gateway reports it (`POST /cache/report-corrupt`) and skips the track. The broker does not take the report on trust, since a fetch can be cut short in transit: it re-reads the object itself and, only if that read fails the digest check too, deletes the catalog row and then the object. The next request for the song downloads it again. A `queue/` object that fails was bad when it was uploaded; it is skipped without a report and the queue bucket's expiry removes it. Deploy the db pod, then the broker, then the gateway: the broker's catalog call needs the new `base_paths` argument, and the gateway's report needs the broker's route.

#### Separate queue and cache buckets

By default one bucket holds both the songs waiting to be played and the cached ones. Set `cache_bucket_name` to split them, so the cache can have its own retention, access policy and cost:

```
music:
  storage:                       # broker
    bucket_name: my-queue-bucket
    cache_bucket_name: my-cache-bucket
  download:
    storage:                     # downloader and gateway
      bucket_name: my-queue-bucket
      cache_bucket_name: my-cache-bucket
```

With the split on, `bucket_name` is the queue bucket and a song is cached only after it has played:

1. The downloader uploads the song to the queue bucket as `queue/<file>` (the file name carries a content digest, see Object integrity), and the player reads it from there.
2. When the track plays to the end, the broker copies it to the cache bucket as `cache/<file>` (the same name, so the digest goes with it), adds it to the cache catalog, and deletes the queue object. A track that is skipped, cleared, or dropped when the guild closes is only deleted.
3. A later request for the same song is a cache hit and plays from the cache bucket.

Which bucket an object is in is decided by its key: `cache/` keys are in the cache bucket and anything else in the queue bucket. Objects and catalog rows from before the split are already `cache/` keys, so the old bucket just becomes the cache bucket and nothing is migrated. Give the queue bucket an expiry of a few days as a safety net: anything the broker could not clean up (a crash between steps, a failed copy) is removed, and a failed copy is logged rather than raised.

Set `cache_bucket_name` on the broker, downloader and gateway together, after all three run a version that knows it. The downloader only uses it to pick the `queue/` prefix and never touches the cache bucket. The broker needs read and write access to both buckets, the gateway read access to both, and the downloader write access to the queue bucket.

### Additonal Reads

For additonal reading:

- [Terminology](./music/terminology.md)
- [Background Tasks](./music/background.md)
- [Video Download Flow](./music/flow.md)
- [Discord Messaging](./messaging.md)
- [Retry Backoff System](./music/retry_backoff.md)