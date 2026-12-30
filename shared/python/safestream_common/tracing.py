# shared/python/safestream_common/tracing.py
"""OpenTelemetry setup and trace propagation across Kafka (rule 10, ADR-0006).

Services always get a real `TracerProvider`, so spans and trace ids exist even
when export is disabled (`OTEL_ENABLED=false`); only the exporter is skipped.
Trace context crosses Kafka as W3C `traceparent` / `tracestate` message
headers.
"""

from __future__ import annotations

import socket
from collections.abc import Iterable

from opentelemetry import context as otel_context
from opentelemetry import propagate, trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import SpanProcessor, TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased

from safestream_common.config import ServiceSettings

KafkaHeaders = list[tuple[str, bytes]]


def service_resource(settings: ServiceSettings) -> Resource:
    """Who emitted a signal; the same for traces, metrics and logs."""
    return Resource.create(
        {
            "service.name": settings.service_name,
            "service.version": settings.service_version,
            # Tells replicas apart; the container id under Compose.
            "service.instance.id": socket.gethostname(),
            "deployment.environment": settings.environment,
        }
    )


def build_tracer_provider(
    settings: ServiceSettings, *, span_processor: SpanProcessor | None = None
) -> TracerProvider:
    """Create a provider for `settings`.

    `span_processor` overrides the default exporter (tests pass an in-memory
    one). Without it, an OTLP gRPC exporter is attached only when tracing is
    enabled.
    """
    provider = TracerProvider(
        resource=service_resource(settings),
        sampler=ParentBased(
            TraceIdRatioBased(settings.otel_traces_sampler_ratio)
        ),
    )
    if span_processor is not None:
        provider.add_span_processor(span_processor)
    elif settings.otel_enabled:
        # Imported lazily: the gRPC stack is heavy and unused when disabled.
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
            OTLPSpanExporter,
        )

        provider.add_span_processor(
            BatchSpanProcessor(
                OTLPSpanExporter(endpoint=settings.otel_exporter_otlp_endpoint)
            )
        )
    return provider


def configure_tracing(settings: ServiceSettings) -> TracerProvider:
    """Build the provider and install it globally. Call once at startup."""
    provider = build_tracer_provider(settings)
    trace.set_tracer_provider(provider)
    return provider


def inject_kafka_headers(
    headers: KafkaHeaders | None = None,
    *,
    context: otel_context.Context | None = None,
) -> KafkaHeaders:
    """Return `headers` plus the current (or given) trace context."""
    carrier: dict[str, str] = {}
    propagate.inject(carrier, context=context)
    out = [(k, v) for k, v in (headers or []) if k not in carrier]
    out.extend((k, v.encode("ascii")) for k, v in carrier.items())
    return out


def extract_kafka_context(
    headers: Iterable[tuple[str, bytes | None]] | None,
) -> otel_context.Context:
    """Rebuild the producer's trace context from Kafka message headers."""
    carrier: dict[str, str] = {}
    for key, value in headers or ():
        if value is None:
            continue
        try:
            carrier[key.lower()] = value.decode("ascii")
        except UnicodeDecodeError:
            continue
    return propagate.extract(carrier)
