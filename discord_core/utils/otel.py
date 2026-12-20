import secrets
from contextvars import ContextVar
from enum import Enum
from functools import partial
from contextlib import asynccontextmanager, contextmanager
from opentelemetry import trace
from opentelemetry.trace.status import StatusCode
from opentelemetry.metrics import get_meter_provider, Observation

from discord_core.utils.loop_health import LOOP_HEALTH, heartbeat_observation_value

TRACER = trace.get_tracer(__name__)

#: The API version of the request being handled, set by the server for the length of the
#: handler so the SERVER span the handler opens can carry it (see tag_api_version).
SERVED_API_VERSION: ContextVar[str | None] = ContextVar('served_api_version', default=None)
METER_PROVIDER = get_meter_provider().get_meter(__name__, '0.0.1')

class MetricNaming(Enum):
    '''
    Every metric this project emits, under one naming scheme.

    The scheme, applied 2026-09-17 after the names had grown one PR at a time:

    1. **Underscores, never dots.** OTLP normalises `broker.entries` to
       `broker_entries` on the way into Mimir, so a dotted source name was a
       second spelling of the same series that only the emitting code ever saw.
    2. **One name per concept; dimensions are labels.** Two names for the same
       measurement taken by different pods is redundant -- `job` already
       separates them. Two names for the same measurement taken by ONE pod needs
       a label, because `job` does not.
    3. **Units in the name when they are not obvious** -- `_seconds`, `_bytes`.
       A gauge called `cache_filesystem_max` does not say what it counts.
    4. **No `_count` on a gauge.** Prometheus reserves `_count` for the count
       half of a histogram or summary, so `download_failure_count` read as a
       counter and was a gauge.

    This rename is deliberately breaking. Two docker-apps alerts and several
    dashboard panels query the old names and are fixed in a fast follow; there
    is no dual-emission window, so between the two merges those panels are blank
    and `discord-db-postgres-unreachable` cannot fire. That is a conscious
    trade, not an oversight -- see the PR that introduced this.
    '''
    # Shared by every image.
    #
    # ``heartbeat`` is the old name for both of the next two, which split what it mixed: a background worker
    # completing iterations, and an HTTP server accepting requests. It is emitted next to them until the
    # dashboards and alerts have moved, then it goes (tnoff/discord-bot#1254).
    HEARTBEAT = 'heartbeat'

    # Whether a background worker is completing iterations: 1 while it is, 0 once it has gone its staleness
    # window without one, ``worker`` says which. Driven by LoopHealth, the same bit the pod's probe reads, and
    # absent for a worker that is not registered in this process, so it never leaves a permanent 0.
    WORKER_HEALTHY = 'worker_healthy'

    # Whether an HTTP server is accepting requests: 1 while it is, 0 once it is draining or stopped, ``server``
    # says which. Separate from worker_healthy because a draining server is not an unhealthy worker.
    SERVER_UP = 'server_up'

    # How late the asyncio event loop wakes a sleeping task, max since the last
    # export. Every pod emits it (started from run_loop); `job` separates them.
    # heartbeat only catches a wedge of tens of seconds, this catches a stall of
    # a few hundred milliseconds.
    EVENT_LOOP_LAG_SECONDS = 'event_loop_lag_seconds'

    # Which phase the pod is in: 0 starting, 1 running, 2 draining, 3 closing, 4 stopped
    # (utils/pod_lifecycle.py). Every pod emits it, `pod` separates them, and it joins
    # pod_ready_check on that label. A pod killed mid-drain leaves a last value below 4.
    POD_LIFECYCLE_PHASE = 'pod_lifecycle_phase'

    # How long the pod has spent draining, in seconds, from DRAINING until STOPPED (the final
    # value is the whole drain; while it is still draining it is the time so far). Absent
    # before DRAINING. It exists to compare against terminationGracePeriodSeconds: a drain
    # that reaches the grace period is SIGKILLed, and this warns before that happens.
    POD_LIFECYCLE_DRAIN_SECONDS = 'pod_lifecycle_drain_seconds'

    # Readiness. Two metrics, not one, because a pod reporting its OWN health and
    # the bot PROBING a peer answer different questions -- and folding them into
    # one name would make every query depend on remembering a filter, where a
    # forgotten filter reads as a plausible number rather than an error.
    #
    # Replaces broker.ready_check and database.ready_check, and every pod emits it
    # -- which is what keeps it here. Its sibling, the bot's probe OF a peer, is
    # bot-only and lives in utils/bot_metrics.py.
    POD_READY_CHECK = 'pod_ready_check'

    # Results queued awaiting a consumer, wherever they queue. The broker holds
    # the bot-ready download and search queues; the bot holds its dispatch result
    # queues. Same measurement, different pods, so `job` separates them and
    # `result_type` separates the broker's two -- there is no reason for a pod
    # name in the metric itself when `job` already carries one.
    #
    # It was broker_result_queue_depth and dispatch_result_queue_depth, which
    # measured the same thing under two names and could not be summed or compared.
    RESULT_QUEUE_DEPTH = 'result_queue_depth'

    # One family for every queue a pod holds work in, whatever holds it (Redis, an asyncio.Queue):
    # `queue` says which, `state` says what the count is of (waiting: stored and untaken; held: taken and
    # not yet finished). It replaces the per-queue names below and the ones in the pod metrics modules
    # (tnoff/discord-bot#1254); they are emitted beside it until the dashboards and alerts have moved.
    QUEUE_DEPTH = 'queue_depth'

    # Queue workers. One set of names for the downloader and the search pod,
    # which emit the same three measurements from different processes -- already
    # separated by `job`, and by the `background_job` attribute the base class
    # has always set. Two name prefixes for it bought nothing.
    QUEUE_WORKER_DEPTH = 'queue_worker_depth'
    QUEUE_WORKER_BACKOFF_SECONDS = 'queue_worker_backoff_seconds'
    # A GAUGE of the current failure queue, not a counter of failures. The old
    # name said _count and it has never been one.
    QUEUE_WORKER_FAILURES = 'queue_worker_failures'

    # Seams.
    # 1 when a peer has been missing a route this client calls for longer than
    # the grace window. Deliberately NOT named for the mismatch itself: a
    # mismatch inside the window is the normal middle of a rolling update, and a
    # metric that fired on it would be muted within a week. The breach is the
    # part worth alerting on.
    SEAM_CONTRACT_BREACH = 'seam_contract_breach'
    # Incremented when a peer's response body fails validation. A COUNTER, not a
    # gauge: unlike the breach above there is no steady state to observe, only
    # events, and a rate() over this is what distinguishes one malformed row from
    # a peer that has drifted wholesale.
    SEAM_RESPONSE_INVALID = 'seam_response_invalid'

    # Every pod-to-pod HTTP request, from both ends: `api_side` is `served` for the
    # pod that handled it and `called` for the pod that made it, `path` the route
    # template and `api_version` the version it was under (`v1`, or `unversioned`
    # for a path with no prefix). One name for both ends, as the scheme says --
    # `job` says which pod, the label says which side of the call. What a retiring
    # unversioned path is checked against: it is safe to remove when nothing is
    # served `unversioned` any more (#1297).
    API_REQUESTS = 'api_requests'

    # Outcome of every HttpDispatchClient call -- success, failure, or a call the
    # circuit breaker refused outright. The bot and the broker both speak the
    # dispatch seam through that client, which is what keeps this name here
    # rather than in a tier module.
    #
    # `dispatch` names the SEAM, not a pod, and gets the same exception
    # broker_entries does. It was 'discord_bot.dispatch.request.count', the one
    # instrument in this project named by a hardcoded string rather than an enum
    # member -- which is exactly why three renames walked past it while it stayed
    # dotted, prefixed with a pod that emits a minority of its series, and
    # suffixed `_count` on a counter. tests/checks/test_metric_ownership.py now
    # fails any instrument named off-enum, so the next one cannot hide the same way.
    DISPATCH_REQUEST = 'dispatch_request'

class AttributeNaming(Enum):
    '''
    More generic span attribute constants
    '''
    RETRY_COUNT = 'retry_count'
    BACKGROUND_JOB = 'background_job'
    WORKER = 'worker'
    QUEUE = 'queue'
    STATE = 'state'
    SERVER = 'server'
    OUTCOME = 'outcome'
    # The route TEMPLATE a client called ('/dispatch/send'), never a filled-in
    # path: templates are bounded by the route table, request ids are not.
    PATH = 'path'
    # Readiness dimensions. POD names the pod reporting its own health;
    # SOURCE/TARGET name the two ends of a peer probe.
    POD = 'pod'
    SOURCE = 'source'
    TARGET = 'target'
    # Separates the broker's download and search result streams, which share
    # a job and so cannot be told apart by `job` alone.
    RESULT_TYPE = 'result_type'
    # Which side of the voice stack counted a session: the cog's player
    # objects, or discord.py's sockets.
    TRACKED_BY = 'tracked_by'
    ZONE = 'zone'
    # Provider-agnostic egress exit the download traffic left from (see
    # utils/integrations/egress_probe.py).  High-cardinality attribution lives on
    # spans/logs, never a metric label.
    # Which pod-to-pod seam a contract check is about ('broker', 'database', ...).
    # Low cardinality by construction: there are five seams and there will not be
    # many more. The MISSING ROUTES are not a label -- that would put up to 33
    # values on one series -- they go in the log line and the span.
    SEAM = 'seam'
    # Why a seam check is unhappy: routes_missing, or no_contract_endpoint for a
    # peer predating the advertisement. Separate values because an operator
    # rolling the advertisement out wants to alert on one and not yet the other.
    SEAM_CONTRACT_REASON = 'seam_contract_reason'
    # Which client on the seam, for pods that run several. The bot speaks the
    # database seam through three store clients at three prefixes; without this
    # they share one label set and a breach cannot be attributed to one of them.
    # The client's ROUTE_PREFIX, or '' for a seam that has none.
    SEAM_PREFIX = 'seam_prefix'
    # The model that rejected the body. Low cardinality by construction -- it is
    # a class name from this build, not anything the peer controls.
    SEAM_RESPONSE_MODEL = 'seam_response_model'
    # Which API version a request was under: `v1`, or `unversioned`. A metric label
    # on api_requests and an attribute on the SERVER span that handled it and the
    # CLIENT span that made it. Low cardinality: one value per major per pod.
    API_VERSION = 'api_version'
    # Which end of a pod-to-pod request api_requests was counted at: `served` or `called`.
    API_SIDE = 'api_side'
    EGRESS_HOSTNAME = 'egress.hostname'
    EGRESS_IP = 'egress.ip'
    # Why a queue submit was refused (PutsBlocked / QueueFull). Set on the
    # seam spans, which stay OK: a refusal is a decision, not a fault, and
    # marking it ERROR is what inflates the seam's error rate.
    SUBMIT_REJECTION = 'queue.submit_rejection'
    # Set on the retryable fallback only, so absence means a classification
    # branch matched. True there means the message is an understood transient
    # failure (socks timeout, yt-dlp EOFError); FALSE means nothing recognised
    # it at all, which is the signature of a matcher gone stale against reworded
    # upstream text -- the failure mode that hid the dead age-gate matcher.
    # Querying for false is what surfaces the next one.
    DOWNLOAD_ERROR_CLASSIFIED = 'download.error_classified'

class MediaRequestNaming(Enum):
    '''
    Media request naming
    '''
    SEARCH_STRING = 'music.media_request.search_string'
    REQUESTER = 'music.media_request.requester'
    GUILD = 'music.media_request.guild'
    SEARCH_TYPE = 'music.media_request.search_type'
    UUID = 'music.media_request.uuid'

class MusicMediaDownloadNaming(Enum):
    '''
    Music media download naming
    '''
    VIDEO_URL = 'music.media_download.video_url'
    VIDEO_ID = 'music.media_download.video_id'
    EXTRACTOR = 'music.media_download.extractor'

def capture_span_context() -> dict | None:
    '''
    Capture the currently-active span context as a JSON-serialisable dict.
    Returns None when no valid span is active (e.g. during background tasks or
    when the no-op tracer is in use).
    '''
    ctx = trace.get_current_span().get_span_context()
    if not ctx.is_valid:
        return None
    return {
        'trace_id': ctx.trace_id,
        'span_id': ctx.span_id,
        'trace_flags': int(ctx.trace_flags),
    }

def span_links_from_context(span_context: dict | None) -> list:
    '''
    Reconstruct a list of trace.Link objects from a dict produced by
    capture_span_context().  Returns an empty list when the context is None
    or cannot be reconstructed into a valid SpanContext.
    '''
    if not span_context:
        return []
    ctx = trace.SpanContext(
        trace_id=span_context['trace_id'],
        span_id=span_context['span_id'],
        is_remote=True,
        trace_flags=trace.TraceFlags(span_context['trace_flags']),
    )
    if not ctx.is_valid:
        return []
    return [trace.Link(ctx)]

class DispatchNaming(Enum):
    '''
    Dispatch system attribute constants
    '''
    REQUEST_ID = 'dispatch.request_id'
    PROCESS_ID = 'dispatch.process_id'

def _set_ok_unless_already_set(span) -> None:
    '''
    Stamp OK on a span only when its body left the status UNSET.

    Callers that handle an error and *return* rather than raise — the
    "return an error result" pattern used all over the download, retry and
    dispatch paths — set StatusCode.ERROR themselves and then exit the
    context manager normally.  OTel treats OK as final and lets it override
    ERROR, so an unconditional set_status(OK) on the normal-exit path silently
    turns every handled failure green in Tempo.  Only fill in OK when nobody
    else has spoken.

    A non-recording span (sampled out, or no SDK configured) exposes no
    ``status``; set_status is a no-op there, so stamp it and move on.
    '''
    status = getattr(span, 'status', None)
    if status is None or status.status_code is StatusCode.UNSET:
        span.set_status(StatusCode.OK)

def tag_api_version(span, kind) -> None:
    '''Put the served request's API version on a SERVER span, so a trace shows which path version
    a client reached. Other kinds are left alone: a child span inside the handler is not the request.'''
    version = SERVED_API_VERSION.get()
    if version and kind == trace.SpanKind.SERVER:
        span.set_attribute(AttributeNaming.API_VERSION.value, version)

@contextmanager
def otel_span_wrapper(span_name: str,
                      kind: trace.SpanKind = trace.SpanKind.INTERNAL,
                      attributes: dict = None,
                      context=None,
                      links: list | None = None):
    '''
    Wrap a generic span
    '''
    with TRACER.start_as_current_span(span_name, kind=kind, context=context, links=links or []) as span:
        tag_api_version(span, kind)
        if attributes:
            span.set_attributes(attributes)
        try:
            yield span
            _set_ok_unless_already_set(span)
        except Exception as e:
            span.set_status(StatusCode.ERROR)
            span.record_exception(e)
            raise e
        finally:
            pass

def unsampled_context():
    '''
    A context whose span is not sampled, for propagating "do not record" to a peer.

    Skipping the client span (async_untraced_span) is not enough for a call that crosses a
    process: the peer extracts whatever traceparent the request carries, so a call made under a
    live span still lands its server-side span in that span's trace -- which is how a
    per-track heartbeat grew one gateway-intent trace past Tempo's max_bytes_per_trace.
    Injecting this context instead sends a traceparent with the sampled flag clear, and a
    ParentBased sampler (the SDK default) then records nothing for the peer's spans either.

    Reuses the active trace id when there is one so logs that carry it still correlate;
    mints one otherwise, because an invalid context injects no header at all.
    '''
    current = trace.get_current_span().get_span_context()
    trace_id = current.trace_id if current.is_valid else (secrets.randbits(128) or 1)
    span_context = trace.SpanContext(
        trace_id=trace_id, span_id=secrets.randbits(64) or 1, is_remote=False,
        trace_flags=trace.TraceFlags(trace.TraceFlags.DEFAULT))
    return trace.set_span_in_context(trace.NonRecordingSpan(span_context))

@asynccontextmanager
async def async_untraced_span():
    '''
    Stand-in for async_otel_span_wrapper that starts no span at all.

    Background pollers re-run on a fixed interval whether or not anything has
    happened, so every tick they emit is noise at a rate set by the poll
    interval rather than by real work — the same problem
    RedisDownloadWorker._peek_next_request solved with suppress_instrumentation().
    That helper only silences *auto*-instrumented spans, so it cannot suppress a
    manual TRACER.start_as_current_span; a poller on a hand-rolled span has to
    skip creating it instead.

    Yields the non-recording INVALID_SPAN so a shared body can keep calling
    set_attributes / set_status / record_exception unconditionally — they are
    all no-ops on it — and needs no branch for the untraced case.

    A tolerated failure still reaches the operator: pollers log it at WARNING.
    '''
    yield trace.INVALID_SPAN

@asynccontextmanager
async def async_otel_span_wrapper(span_name: str,
                                   kind: trace.SpanKind = trace.SpanKind.INTERNAL,
                                   attributes: dict = None,
                                   context=None,
                                   links: list | None = None):
    '''
    Wrap a generic span in an async context manager
    '''
    with TRACER.start_as_current_span(span_name, kind=kind, context=context, links=links or []) as span:
        tag_api_version(span, kind)
        if attributes:
            span.set_attributes(attributes)
        try:
            yield span
            _set_ok_unless_already_set(span)
        except Exception as e:
            span.set_status(StatusCode.ERROR)
            span.record_exception(e)
            raise

def create_observable_gauge(meter_provider, name: str, function, description: str, unit: str = '1'):
    '''
    Yield a loop callback method for heartbeat
    '''
    meter_provider.create_observable_gauge(
        name=name,
        callbacks=[function],
        unit=unit,
        description=description,
    )

def publish_worker_health(name: str, description: str | None = None) -> None:
    '''
    Publish the health gauges for one background worker: ``worker_healthy``, and the legacy ``heartbeat`` beside it.

    Call it where the worker registers with LOOP_HEALTH. Both emit nothing for a worker not registered in this
    process, so neither can leave a permanent 0. ``description`` is the legacy gauge's.

    ``worker_healthy`` is ONE gauge per process whose callback reports every registered worker, not one gauge
    per worker the way ``heartbeat`` is. ``heartbeat`` can be one each only because every worker gives it a
    different description: the SDK treats an instrument with the same name, unit and description as the one
    that exists and drops the new callback, so identical per-worker gauges would publish only the first
    worker to register. Calling this once per worker is still right, and harmless: after the first call the
    ``create`` returns the gauge that is there.
    '''
    create_observable_gauge(METER_PROVIDER, MetricNaming.HEARTBEAT.value,
                            partial(loop_heartbeat_observations, name),
                            description or f'{name} worker heartbeat')
    create_observable_gauge(METER_PROVIDER, MetricNaming.WORKER_HEALTHY.value, worker_healthy_observations,
                            'Whether a background worker is completing iterations: 1 while it is, 0 once it has '
                            'gone its staleness window without one')


def worker_healthy_observations(_options=None):
    '''``worker_healthy`` callback: every registered worker, as ``loop_heartbeat_observations`` reports each.'''
    observations = []
    for name in LOOP_HEALTH.names():
        value = heartbeat_observation_value(name)
        if value is not None:
            observations.append(Observation(value, attributes={AttributeNaming.WORKER.value: name}))
    return observations


def server_up_observations(name: str, serving: bool):
    '''``server_up`` observation for one HTTP server: 1 while it is accepting requests, else 0.'''
    return [Observation(1 if serving else 0, attributes={AttributeNaming.SERVER.value: name})]


def loop_heartbeat_observations(job_name: str, _options=None):
    '''
    Heartbeat gauge callback for a background loop, driven by LoopHealth.

    1 while the loop is completing iterations, 0 once it has gone its staleness
    window without one — the same bit the health server's probe reads, so the
    alert and the probe can never disagree. Emits nothing at all when the loop
    isn't registered in this process, so a loop that legitimately doesn't run
    here (e.g. the bot-side download loop under HA) leaves no permanently-0
    series to trip the stalled-loop alert.

    Bind with functools.partial(loop_heartbeat_observations, 'job_name') when
    registering the gauge.
    '''
    value = heartbeat_observation_value(job_name)
    if value is None:
        return []
    return [
        Observation(value, attributes={
            AttributeNaming.BACKGROUND_JOB.value: job_name,
        })
    ]
