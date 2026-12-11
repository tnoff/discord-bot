Removes the commands pod's own expand-and-queue path (`enqueue_media_requests`), now that the search pod queues each `!play` track (#1356). `MediaEnqueuer` no longer takes the search-queue and download clients or the queue-priority map.
The config reference says `music.media_search_client.url` is where `!play` inputs are posted.
