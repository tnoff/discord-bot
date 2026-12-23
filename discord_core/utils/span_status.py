'''
Every span leaves a pod with a status: OK or ERROR, never UNSET.

OTel's own convention is to leave a span UNSET when it succeeded, and that is what every instrumentation library does:
the SQLAlchemy ``SELECT``/``INSERT``/``connect`` spans, the Redis spans, a client library's own. But a span with no
status cannot be told from one nobody looked at, a dashboard that counts OK and ERROR has a third bucket it cannot
read, and a rate alert on ``status_code`` has to know which libraries leave it blank. So the pod answers for every
span it emits: its own wrappers set the status (``otel.async_otel_span_wrapper`` and the server wrappers do, including
for a cancellation, which is neither a success nor an exception), and whatever they or a library left UNSET is
filled in OK as the span ends.

OK is right for what is left, not a guess: an exception that crossed a span's ``with`` block is ERROR from the SDK
itself, and a handled failure sets ERROR before the span ends. A span still UNSET at that point finished its body.
The one case this cannot tell is a library span cut short by a cancellation, which is filled OK; the pod's own spans
are not left to this (see above).
'''
from opentelemetry.sdk.trace import SpanProcessor
from opentelemetry.trace.status import StatusCode


class FillSpanStatus(SpanProcessor):
    '''Mark a span OK as it ends when nothing set its status. Register it on the pod's TracerProvider.'''

    def _on_ending(self, span) -> None:
        '''The SDK calls this while the span is still writable, which ``on_end`` no longer allows.'''
        if span.status.status_code is StatusCode.UNSET:
            span.set_status(StatusCode.OK)
