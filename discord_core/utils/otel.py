from collections.abc import Iterable
from contextvars import ContextVar
from enum import Enum
from contextlib import asynccontextmanager, contextmanager
from opentelemetry import trace
from opentelemetry.trace.status import StatusCode
from opentelemetry.metrics import get_meter_provider, Observation

from discord_core.utils.loop_health import LOOP_HEALTH, heartbeat_observation_value

TRACER = trace.get_tracer(__name__)

#: The API version of the request being handled, set by the server for the length of the
#: handler so the SERVER span the handler opens can carry it (see tag_api_version).
SERVED_API_VERSION: ContextVar[str | None] = ContextVar('served_api_version', default=None)
#: Attributes a client operation (a guild, a request uuid) wants on the CLIENT span of the call it is about
#: to make, set for the length of that operation. With request spans on, the call's retry span is the one
#: client span, and this is how the operation reaches it without opening a span of its own.
CLIENT_OPERATION_ATTRIBUTES: ContextVar[dict | None] = ContextVar('client_operation_attributes', default=None)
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
    # These two replaced ``heartbeat{background_job}``, which mixed a background worker completing iterations
    # with an HTTP server accepting requests (tnoff/discord-bot#1254).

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


    # Readiness. Two metrics, not one, because a pod reporting its OWN health and
    # the bot PROBING a peer answer different questions -- and folding them into
    # one name would make every query depend on remembering a filter, where a
    # forgotten filter reads as a plausible number rather than an error.
    #
    # Replaces broker.ready_check and database.ready_check, and every pod emits it
    # -- which is what keeps it here. Its sibling, the bot's probe OF a peer, is
    # bot-only and lives in utils/bot_metrics.py.
    POD_READY_CHECK = 'pod_ready_check'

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

#: The `origin` value for work that came from outside the pods: a Discord user's command.
ORIGIN_EXTERNAL = 'external'


class AttributeNaming(Enum):
    '''
    More generic span attribute constants
    '''
    RETRY_COUNT = 'retry_count'
    BACKGROUND_JOB = 'background_job'
    WORKER = 'worker'
    QUEUE = 'queue'
    # Where the work a SERVER span serves came from. Only the outside world sets it, as `external`: a Discord user's
    # command is a SERVER span like a request from another pod, but it is not one of ours, and an error rate over it
    # means something different. A span without it is a request from a pod of ours.
    ORIGIN = 'origin'
    STATE = 'state'
    SERVER = 'server'
    OUTCOME = 'outcome'
    # Which probe a health check answered: liveness (/health) or readiness (/ready).
    PROBE = 'probe'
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
    # Which API version a request was under: `v1`, or `unversioned`. An attribute on the SERVER span
    # that handled it and the CLIENT span that made it, and a spanmetrics dimension. Low cardinality: one value per major per pod.
    API_VERSION = 'api_version'
    # The route TEMPLATE a request matched (`/v1/guilds/{guild_id}/claim`), never the concrete path:
    # bounded by the route list, which is what lets spanmetrics carry it as a dimension. Semconv name.
    HTTP_ROUTE = 'http.route'
    HTTP_REQUEST_METHOD = 'http.request.method'
    # Set on the span of a poll that found nothing to do. The collector drops such spans (when OK) from
    # what it stores, after spanmetrics has counted them: see docker-apps monitoring/collector.
    IDLE_POLL = 'discord.idle_poll'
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

def parent_context(span_context: dict | None):
    '''
    The context that makes a span a child of the span ``capture_span_context`` serialised, or None when there is
    none or it is unusable. Pass it as ``context=``.

    Use it where one unit of work crosses a queue and the hop is one-to-one and bounded: the item's spans then
    share a trace. Where the relationship fans out or the wait is unbounded, link instead.
    '''
    if not span_context:
        return None
    ctx = trace.SpanContext(
        trace_id=span_context['trace_id'],
        span_id=span_context['span_id'],
        is_remote=True,
        trace_flags=trace.TraceFlags(span_context['trace_flags']),
    )
    if not ctx.is_valid:
        return None
    return trace.set_span_in_context(trace.NonRecordingSpan(ctx))

class DispatchNaming(Enum):
    '''
    Dispatch system attribute constants
    '''
    REQUEST_ID = 'dispatch.request_id'
    PROCESS_ID = 'dispatch.process_id'

def set_ok_unless_already_set(span) -> None:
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

def mark_idle_poll(span=None) -> None:
    '''Mark `span` (default: the current one) as a poll that found nothing, so the collector keeps it out of
    Tempo. Only an OK span is ever dropped; an ERROR keeps its trace whatever it carries.'''
    (span or trace.get_current_span()).set_attribute(AttributeNaming.IDLE_POLL.value, True)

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
            set_ok_unless_already_set(span)
        except Exception as e:
            span.set_status(StatusCode.ERROR)
            span.record_exception(e)
            raise e
        finally:
            pass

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
            set_ok_unless_already_set(span)
        except Exception as e:
            span.set_status(StatusCode.ERROR)
            span.record_exception(e)
            raise

@asynccontextmanager
async def consumer_span(span_name: str, queue: str, attributes: dict | None = None,
                        span_contexts: Iterable[dict | None] = (), parent: dict | None = None):
    '''
    The span one claimed queue item is processed under: kind CONSUMER, with the queue it came from.

    Every worker that takes an item off a queue opens one of these around that item, so the consumer
    error-rate rule and the spanmetrics `queue` dimension see all of them, and nobody has to remember
    which kind a worker's span should be. The item's own failure belongs on the span: leave a deliberate
    rejection OK and set ERROR for a fault, as `async_otel_span_wrapper` does for an exception that
    escapes the block.

    span_name : Span name, `{prefix}.{what}`
    queue : The queue the item came from, as it is named on `queue_depth`
    attributes : Anything else the span should carry
    span_contexts : Serialised span contexts (`capture_span_context`) of whatever produced the item,
        each of which becomes a link; a missing one is skipped, so a payload that carries none still works
    parent : Serialised span context to open this span as a child of, for an item whose spans belong in one
        trace (see ``parent_context``); None, or an unusable one, opens it as it would be with no parent given
    '''
    links = [link for context in span_contexts for link in span_links_from_context(context)]
    async with async_otel_span_wrapper(span_name, kind=trace.SpanKind.CONSUMER,
                                       attributes={AttributeNaming.QUEUE.value: queue, **(attributes or {})},
                                       context=parent_context(parent), links=links) as span:
        yield span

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

def worker_healthy_observations(_options=None):
    '''``worker_healthy`` callback: 1 or 0 for every worker registered in this process, none for one that is not.'''
    observations = []
    for name in LOOP_HEALTH.names():
        value = heartbeat_observation_value(name)
        if value is not None:
            observations.append(Observation(value, attributes={AttributeNaming.WORKER.value: name}))
    return observations


def server_up_observations(name: str, serving: bool):
    '''``server_up`` observation for one HTTP server: 1 while it is accepting requests, else 0.'''
    return [Observation(1 if serving else 0, attributes={AttributeNaming.SERVER.value: name})]


def publish_worker_health() -> None:
    '''
    Create the ``worker_healthy`` gauge, which reports every worker registered with LOOP_HEALTH.

    Call it where a worker registers with LOOP_HEALTH (the pod runner does for the workers it starts). Calling it
    once per worker is right and harmless: after the first call the ``create`` returns the gauge that is there.

    It is ONE gauge per process whose callback reports every worker registered with LOOP_HEALTH, not one per
    worker: the SDK treats an instrument with the same name, unit and description as the one that exists and
    drops the new callback, so identical per-worker gauges would publish only the first worker to register.
    It emits nothing for a worker that is not registered here, so it cannot leave a permanent 0.
    '''
    create_observable_gauge(METER_PROVIDER, MetricNaming.WORKER_HEALTHY.value, worker_healthy_observations,
                            'Whether a background worker is completing iterations: 1 while it is, 0 once it has '
                            'gone its staleness window without one')
