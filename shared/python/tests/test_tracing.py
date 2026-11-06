# shared/python/tests/test_tracing.py
"""Tracer provider setup and trace propagation through Kafka headers."""

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)

from safestream_common.config import ServiceSettings
from safestream_common.tracing import (
    build_tracer_provider,
    extract_kafka_context,
    inject_kafka_headers,
)


def settings(**overrides: object) -> ServiceSettings:
    base: dict[str, object] = {
        "service_name": "unit",
        "service_version": "1.2.3",
    }
    return ServiceSettings(**{**base, **overrides})  # type: ignore[arg-type]


def test_provider_carries_service_resource() -> None:
    provider = build_tracer_provider(settings(environment="ci"))
    attrs = provider.resource.attributes
    assert attrs["service.name"] == "unit"
    assert attrs["service.version"] == "1.2.3"
    assert attrs["deployment.environment"] == "ci"


def test_spans_exist_when_export_is_disabled() -> None:
    provider = build_tracer_provider(settings())
    with provider.get_tracer("t").start_as_current_span("s") as span:
        assert span.get_span_context().is_valid


def test_custom_processor_receives_spans() -> None:
    exporter = InMemorySpanExporter()
    provider = build_tracer_provider(
        settings(), span_processor=SimpleSpanProcessor(exporter)
    )
    with provider.get_tracer("t").start_as_current_span("unit-span"):
        pass
    assert [s.name for s in exporter.get_finished_spans()] == ["unit-span"]


def test_zero_sample_ratio_drops_root_spans() -> None:
    provider = build_tracer_provider(settings(otel_traces_sampler_ratio=0.0))
    with provider.get_tracer("t").start_as_current_span("s") as span:
        assert not span.is_recording()


def test_trace_context_round_trips_through_kafka_headers(
    tracer_provider: TracerProvider, span_exporter: InMemorySpanExporter
) -> None:
    tracer = tracer_provider.get_tracer("t")
    with tracer.start_as_current_span("produce") as producer_span:
        headers = inject_kafka_headers([("schema", b"content_event")])

    assert ("schema", b"content_event") in headers
    assert any(k == "traceparent" for k, _ in headers)

    with tracer.start_as_current_span(
        "consume", context=extract_kafka_context(headers)
    ):
        pass

    produce, consume = span_exporter.get_finished_spans()
    assert consume.context.trace_id == produce.context.trace_id
    assert consume.parent is not None
    assert consume.parent.span_id == producer_span.get_span_context().span_id


def test_inject_replaces_a_stale_traceparent(
    tracer_provider: TracerProvider,
) -> None:
    stale = [("traceparent", b"00-" + b"0" * 31 + b"1-" + b"0" * 15 + b"1-01")]
    with tracer_provider.get_tracer("t").start_as_current_span("s"):
        headers = inject_kafka_headers(stale)
    values = [v for k, v in headers if k == "traceparent"]
    assert len(values) == 1
    assert values != [stale[0][1]]


@pytest.mark.parametrize(
    "headers",
    [None, [], [("traceparent", None)], [("traceparent", b"\xff\xfe")]],
)
def test_extract_tolerates_missing_or_garbled_headers(headers: object) -> None:
    ctx = extract_kafka_context(headers)  # type: ignore[arg-type]
    assert not trace.get_current_span(ctx).get_span_context().is_valid
