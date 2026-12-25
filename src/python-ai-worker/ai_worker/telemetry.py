from __future__ import annotations

import re
from contextlib import contextmanager
from typing import Iterator

from opentelemetry import trace
from opentelemetry.trace import Link, Span, SpanContext, TraceFlags, Tracer

W3C_TRACEPARENT_RE = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")


def parse_traceparent(traceparent: str | None) -> SpanContext | None:
    """Parse a W3C traceparent string into an OpenTelemetry remote SpanContext."""
    if not traceparent:
        return None
    match = W3C_TRACEPARENT_RE.match(traceparent.strip().lower())
    if not match:
        return None

    trace_id_hex, span_id_hex, flags_hex = match.groups()
    trace_id = int(trace_id_hex, 16)
    span_id = int(span_id_hex, 16)
    if trace_id == 0 or span_id == 0:
        return None

    return SpanContext(
        trace_id=trace_id,
        span_id=span_id,
        is_remote=True,
        trace_flags=TraceFlags(int(flags_hex, 16)),
    )


@contextmanager
def start_linked_worker_span(
    name: str,
    traceparent: str | None,
    tracer: Tracer | None = None,
    attributes: dict[str, object] | None = None,
) -> Iterator[Span]:
    """
    Create an async consumer span linked (via OTel Span Link) to the upstream
    W3C `x-goog-meta-traceparent` stamped by the .NET 10 ingestion API.
    """
    active_tracer = tracer or trace.get_tracer("scada.ai.worker")
    parent_ctx = parse_traceparent(traceparent)
    links = [Link(parent_ctx)] if parent_ctx is not None else []

    with active_tracer.start_as_current_span(name, links=links) as span:
        if traceparent:
            span.set_attribute("messaging.gcp.gcs.traceparent", traceparent)
        if parent_ctx is not None:
            span.set_attribute("linked.trace_id", f"{parent_ctx.trace_id:032x}")
            span.set_attribute("linked.parent_span_id", f"{parent_ctx.span_id:016x}")
        if attributes:
            for key, value in attributes.items():
                if value is not None:
                    span.set_attribute(key, value)
        yield span
