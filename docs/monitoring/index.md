# Monitoring and Observability

This directory contains documentation for monitoring the bot's seven pods using OpenTelemetry (OTLP).

## Overview

Every pod includes comprehensive monitoring capabilities using OpenTelemetry to export **metrics**, **logs**, and **traces** to any OTLP-compatible collector. This provides full observability into the bot's runtime behavior, performance, and issues.

## Documentation

### Core Monitoring Guides

- **[OTLP Configuration](otlp_configuration.md)** - How to configure OpenTelemetry for the bot
- **[Metrics Reference](metrics_reference.md)** - Complete list of available metrics and queries
- **[Trace Linking](trace_linking.md)** - How span links connect the music request lifecycle across async task boundaries
- **[Telemetry Contract](telemetry.md)** - The generated list of every span, metric and log each pod emits
- **[Memory Profiling](memory_profiling.md)** - Guide to using the built-in memory profiler
- **[Process Metrics](process_metrics.md)** - Guide to using the built-in process profiler
- **[GC Object Census](gc_census.md)** - Which Python object types are accumulating
- **[Health Server](health_server.md)** - HTTP liveness/readiness endpoints for Docker/Kubernetes probes
- **[Background Loop Health](loop_health.md)** - How loop health is measured, and how it drives both the `worker_healthy` gauge and the probes

## Observability Components

### Metrics

Every pod exports OpenTelemetry metrics to the OTLP collector when OTLP is enabled:

- **Queue depth and wait** - `queue_depth` and `queue_oldest_wait_seconds` for every queue a pod holds work in
- **Loop and server health** - `worker_healthy` and `server_up` (see [Background Loop Health](loop_health.md))
- **Pod lifecycle** - `pod_lifecycle_phase`, 0 starting through 4 stopped
- **Event-loop lag** - `event_loop_lag_seconds`, the worst wake-up delay since the last export
- **Pod-specific gauges** - voice sessions on the gateway, bundles and registry entries on the broker, and so on; the
  per-pod pages under [Telemetry contract](telemetry.md) list every metric, its labels and what each may hold

**Implementation**: Metrics are implemented using OpenTelemetry's `create_observable_gauge()` with callback functions. The MeterProvider is initialized when OTLP is enabled and metrics are exported to the configured OTLP endpoint.

Three opt-in profilers write their findings to the logs instead: [Memory Profiling](memory_profiling.md),
[Process Metrics](process_metrics.md) and the [GC Object Census](gc_census.md).

See [Metrics Reference](metrics_reference.md) for how to read the metrics.

### Logs

Structured logs are exported to the OTLP collector when enabled:

- **Standard Python Logging** - All bot logs use Python's standard logging module
- **File Rotation** - Logs written to local files with automatic rotation (optional, see `otlp_only`)
- **OTLP Export** - When OTLP is enabled, logs are forwarded to the collector with OpenTelemetry resource attributes
- **OTLP-Only Mode** - Set `logging.otlp_only: true` to skip local file logging entirely and rely solely on OTLP log export
- **Log Levels** - Configurable per-logger levels (DEBUG, INFO, WARNING, ERROR, CRITICAL)

**Implementation**: Logs use Python's `logging` module. By default, `RotatingFileHandler` is used for local file storage. When `otlp_only` is enabled, the file handler is skipped and logs flow exclusively through OpenTelemetry's `LoggingHandler` to the OTLP endpoint.

### Traces

Distributed traces track request flow and timing:

- **Command Execution** - the gateway forwards each command, and the commands pod runs it as a traced span
- **HTTP** - every pod's server request spans, and the outbound calls between pods and to YouTube, Spotify and the like
- **Queue work** - one span per item a worker takes off a queue, linked back to the request that queued it
  ([Trace Linking](trace_linking.md))
- **Background jobs** - a timer-driven pass of a loop is its own span, carrying a `worker` attribute
- **Redis and database calls** - from the instrumentors (Redis everywhere, SQLAlchemy in the db pod)
- **Retry Logic** - spans for the retrying helpers

**Implementation**: Traces use OpenTelemetry's `TracerProvider`. Requests and Redis are instrumented automatically in
every pod, SQLAlchemy in the db pod. Custom spans are created with `otel_span_wrapper` and `async_otel_span_wrapper`
(`discord_core/utils/otel.py`). Spans carry contextual attributes such as `guild_id` and `retry_count`; each pod's
[telemetry page](telemetry.md) lists them.

## Architecture

### OTLP Export Flow

```
Pod process (any of the seven)
    │
    ├─> Metrics (Observable Gauges)
    │       └─> PeriodicExportingMetricReader
    │               └─> OTLPMetricExporter (gRPC)
    │
    ├─> Logs (Python logging)
    │       └─> LoggingHandler
    │               └─> OTLPLogExporter (gRPC)
    │
    └─> Traces (Spans)
            └─> BatchSpanProcessor
                    └─> OTLPSpanExporter (HTTP)
                            │
                            ▼
                    OTLP Collector
                    (metrics and logs over gRPC, traces over HTTP)
```

### Instrumentation

Every pod uses both **automatic** and **manual** instrumentation:

**Automatic Instrumentation:**
- Requests - all outbound HTTP calls
- Redis - every command (the collector drops the noisy ones, see [OTLP Configuration](otlp_configuration.md#high-volume-span-filtering))
- SQLAlchemy - the db pod's queries

**Manual Instrumentation:**
- Span wrappers around commands, server requests and queue work
- Loop health - `worker_healthy`, and the pod runner's lifecycle gauge
- Pod-specific gauges, such as the gateway's voice sessions
