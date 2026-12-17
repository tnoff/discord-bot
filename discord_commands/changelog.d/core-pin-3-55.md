Pinned core-v3.55.0 and dropped `workers/drain.py` for core's `drain_tasks`. No behaviour change: the executor, the guild teardown and the other jobs drain exactly as before. See #1349.
