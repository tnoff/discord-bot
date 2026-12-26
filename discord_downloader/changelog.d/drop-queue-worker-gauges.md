Stop exporting the `queue_worker_*` gauges; the queue is on `queue_depth` and `queue_oldest_wait_seconds`, and the backoff window is logged (#1254).
