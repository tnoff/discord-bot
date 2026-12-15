Dropped `get_nowait` from `DownloadResultQueue` and `RedisDownloadResultQueue`: the broker's download-result worker claims from the list, so the destructive pop has no caller.
