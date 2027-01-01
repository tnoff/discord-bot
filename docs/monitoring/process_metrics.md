# Process Metrics

Guide for using the process metrics profiler (`discord_core/utils/process_metrics.py`, `ProcessMetricsProfiler`) to
watch process-level resource usage. It is one of three opt-in profilers that every pod can start; the others are
[memory profiling](memory_profiling.md) and the [GC object census](gc_census.md).

## Overview

The profiler uses `psutil` to track, for the pod's own process:

- **RSS (Resident Set Size)**: physical memory
- **VMS (Virtual Memory Size)**: virtual memory, including swapped pages
- **USS (Unique Set Size)**: memory unique to this process (the most accurate)
- **CPU usage**, **thread count** and **open file descriptors** (Linux/Unix)

It also reports every child process (the gateway's FFmpeg, for example) with its RSS and CPU, a total with children,
and, where glibc provides `mallinfo2`, the allocator's own view (in-use, free-but-retained, arena, mmapped and
trimmable bytes). In-use climbing means native memory is held; free-retained climbing with in-use flat means
fragmentation the OS never gets back.

## Configuration

```yaml
general:
  monitoring:
    process_metrics:
      enabled: true
      interval_seconds: 15  # How often to log (default 15, minimum 1)
```

## Where the output goes

The profilers log through their own module loggers (`discord_core.utils.process_metrics`), not through `main`, and at INFO. Those
loggers take the root logger's level, which `logging.third_party_log_level` sets (default 30, WARNING), so **set it to
20 or lower or the snapshots are dropped**. They are handled by the root logger, so with OTLP enabled they ship to the
log exporter; no per-logger log file is written for them.

## Output format

One record every `interval_seconds`, `Process metrics:` followed by the summary. The sections that depend on the
process (children, the glibc block, deltas on every snapshot after the first) are left out when they do not apply:

```
**Process Metrics**

Main Process Memory:
  RSS (Physical):       390.45 MB
  VMS (Virtual):       1065.23 MB
  USS (Unique):         385.12 MB

Child Processes (1):
  [4127] ffmpeg       RSS:   41.20 MB  CPU:   3.1%
      ffmpeg -i pipe:0 -f s16le ...

Total (with children):
  Total RSS:            431.65 MB
  Total CPU:              15.4%

Memory Changes (since last snapshot):
  Main RSS Delta:        +0.15 MB
  Main USS Delta:        +0.12 MB
  Total RSS Delta:       +0.15 MB

Glibc Allocator (mallinfo2):
  In-use:               301.10 MB
  Free (retained):       52.40 MB
  Heap (arena):         353.50 MB
  Mmapped:               20.00 MB
  Trimmable:              1.20 MB
  In-use Delta:          +0.10 MB
  Free-retained Delta:   +0.02 MB

Resources:
  Main CPU Usage:         12.3%
  Threads:                  24
  File Descriptors:        156
```
