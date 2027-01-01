# GC Object Census

An opt-in profiler (`discord_core/utils/gc_census.py`, `GcCensusProfiler`) that counts the live Python objects by type
and reports which types are growing. It names a slow object-retention leak that the other two profilers cannot:
[memory profiling](memory_profiling.md) misses retention in CPython raw-domain allocations (the Python heap reads flat),
and native profilers cannot attribute it because they cannot unwind Python frames. A type whose count marches up
snapshot over snapshot is the leak.

It sees only objects the garbage collector tracks (containers and instances, anything that can sit in a reference
cycle). A leak of bare `int`, `str` or `bytes` objects does not show up, but retention leaks are almost always
containers or instances. `gc.get_objects()` over a large heap is not free, which is why it is off by default.

## Configuration

```yaml
general:
  monitoring:
    gc_census:
      enabled: true
      interval_seconds: 300  # How often to take a census (default 300, minimum 1)
      top_n: 25              # Rows in each list (default 25, minimum 1)
```

## Where the output goes

The profilers log through their own module loggers (`discord_core.utils.gc_census`), not through `main`, and at INFO. Those
loggers take the root logger's level, which `logging.third_party_log_level` sets (default 30, WARNING), so **set it to
20 or lower or the snapshots are dropped**. They are handled by the root logger, so with OTLP enabled they ship to the
log exporter; no per-logger log file is written for them.

## Log output

One `GC census:` record per interval. The delta columns appear from the second snapshot on:

```
**GC Object Census**

Objects (gc-tracked):
  Total:                 1,204,551
  Total Delta:              +3,120

Top 25 types by count:
  dict                     310,220  (   +210)
  function                 188,004  (     +0)
  ...

Top growers (Delta count since last snapshot):
  MediaRequest               +1,940
  ...
```

"Top growers" is sorted by growth, not size, because a leaking type can grow steadily without ever being big enough to
make the top-by-count list.
