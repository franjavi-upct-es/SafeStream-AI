# shared/python/tests/test_telemetry.py
"""Metrics, exported logs, HTTP spans and trace context over Redis."""

import json
import logging
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry import metrics as otel_metrics
from opentelemetry import trace
from opentelemetry.sdk._logs.export import (
    InMemoryLogRecordExporter,
    SimpleLogRecordProcessor,
)
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)

from safestream_common import metrics
from safestream_common.config import ServiceSettings
from safestream_common.fanout import InMemoryBroker, pop_trace
from safestream_common.http import TelemetryMiddleware
from safestream_common.logging import configure_logging, get_logger
from safestream_common.telemetry import (
    OtlpLogHandler,
    build_logger_provider,
    build_meter_provider,
    configure_telemetry,
)

SETTINGS = ServiceSettings(service_name="svc", service_version="1")


@pytest.fixture(scope="module")
def reader() -> InMemoryMetricReader:
    # The global meter provider can be set once per process.
    reader = InMemoryMetricReader()
    otel_metrics.set_meter_provider(
        build_meter_provider(SETTINGS, reader=reader)
    )
    return reader


def points(reader: InMemoryMetricReader, name: str) -> list[Any]:
    data = reader.get_metrics_data()
    return [
        point
        for resource in (data.resource_metrics if data else [])
        for scope in resource.scope_metrics
        for metric in scope.metrics
        if metric.name == name
        for point in metric.data.data_points
    ]


def tracing() -> tuple[TracerProvider, InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


def test_metrics_reach_the_provider(reader: InMemoryMetricReader) -> None:
    metrics.decision("block", "threshold", "text")
    metrics.inference("nlp", "m", "v1", 0.2, {"toxic": 0.93})
    metrics.consumer_lag("content.raw", 1, "nlp-worker", 7)

    [verdict] = points(reader, "safestream.decisions")
    assert dict(verdict.attributes) == {
        "decision": "block",
        "reason": "threshold",
        "content_type": "text",
    }
    [score] = points(reader, "safestream.inference.score")
    assert score.explicit_bounds == metrics.SCORE_BUCKETS
    [lag] = points(reader, "safestream.kafka.consumer.lag")
    assert lag.value == 7


def app(
    tracer: trace.Tracer, *, trust_parent: bool = True
) -> tuple[FastAPI, TestClient]:
    application = FastAPI()
    application.add_middleware(
        TelemetryMiddleware,
        tracer_name="svc",
        tracer=tracer,
        trust_parent=trust_parent,
    )

    @application.get("/items/{item_id}")
    async def item(item_id: str) -> str:
        if item_id == "boom":
            raise RuntimeError("boom")
        return item_id

    @application.get("/healthz")
    async def healthz() -> str:
        return "ok"

    return application, TestClient(application, raise_server_exceptions=False)


TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"


def test_http_span_uses_the_route_and_the_callers_trace(
    reader: InMemoryMetricReader,
) -> None:
    provider, spans = tracing()
    _, client = app(provider.get_tracer("t"))
    client.get("/items/42", headers={"traceparent": TRACEPARENT})
    client.get("/items/boom")
    client.get("/wp-admin.php")
    client.get("/healthz")

    ok, failed, unmatched = spans.get_finished_spans()
    assert ok.name == "GET /items/{item_id}"
    assert format(ok.context.trace_id, "032x") == TRACEPARENT.split("-")[1]
    assert failed.attributes["http.response.status_code"] == 500
    assert failed.status.status_code is trace.StatusCode.ERROR
    assert unmatched.name == "GET unmatched"
    routes = {
        (p.attributes["route"], p.attributes["status"])
        for p in points(reader, "safestream.http.request.duration")
    }
    assert routes == {
        ("/items/{item_id}", 200),
        ("/items/{item_id}", 500),
        ("unmatched", 404),
    }


def test_public_edge_ignores_the_callers_trace() -> None:
    provider, spans = tracing()
    _, client = app(provider.get_tracer("t"), trust_parent=False)
    client.get("/items/42", headers={"traceparent": TRACEPARENT})
    [span] = spans.get_finished_spans()
    assert span.parent is None
    assert format(span.context.trace_id, "032x") != TRACEPARENT.split("-")[1]


def test_exported_logs_match_stdout(capsys: Any) -> None:
    exporter = InMemoryLogRecordExporter()
    logger_provider = build_logger_provider(
        SETTINGS, processor=SimpleLogRecordProcessor(exporter)
    )
    provider, _ = tracing()
    configure_logging("svc")
    handler = OtlpLogHandler(logger_provider, "svc")
    root = logging.getLogger()
    root.addHandler(handler)
    try:
        with provider.get_tracer("t").start_as_current_span("s") as span:
            get_logger("svc.module").warning("thing_happened", count=3)
        logging.getLogger("opentelemetry.exporter").error("cannot export")
    finally:
        root.removeHandler(handler)

    [exported] = exporter.get_finished_logs()
    record = exported.log_record
    body = json.loads(str(record.body))
    assert body["event"] == "thing_happened"
    assert body["count"] == 3
    assert body["service"] == "svc"
    assert record.severity_text == "warning"
    assert record.trace_id == span.get_span_context().trace_id
    printed = json.loads(capsys.readouterr().out.splitlines()[0])
    assert {k: printed[k] for k in body if k != "timestamp"} == {
        k: v for k, v in body.items() if k != "timestamp"
    }


def test_disabled_export_still_traces() -> None:
    telemetry = configure_telemetry(SETTINGS)
    assert telemetry.meter_provider is None
    assert telemetry.logger_provider is None
    span = telemetry.tracer_provider.get_tracer("t").start_span("s")
    assert span.get_span_context().is_valid
    telemetry.shutdown()
    telemetry.shutdown()


async def test_live_messages_carry_the_trace() -> None:
    provider, _ = tracing()
    broker = InMemoryBroker()
    with provider.get_tracer("t").start_as_current_span("decide") as span:
        await broker.publish("decisions", {"type": "decision", "data": {}})
    [(_, message)] = broker.published

    context = pop_trace(message)
    assert message == {"type": "decision", "data": {}}
    parent = trace.get_current_span(context).get_span_context()
    assert parent.trace_id == span.get_span_context().trace_id

    # Messages without one, or with rubbish in it, start a new trace.
    assert (
        not trace.get_current_span(pop_trace({"trace": "x"}))
        .get_span_context()
        .is_valid
    )


def test_the_framework_adds_no_telemetry_of_its_own(monkeypatch: Any) -> None:
    """FastAPI's own would duplicate spans and quote rejected input."""
    from pydantic import BaseModel

    from safestream_common.http import NATIVE_TELEMETRY_OFF

    class Body(BaseModel):
        n: int

    provider, spans = tracing()
    monkeypatch.setattr(trace, "get_tracer_provider", lambda: provider)
    application = FastAPI(telemetry=NATIVE_TELEMETRY_OFF)
    application.add_middleware(
        TelemetryMiddleware, tracer_name="svc", tracer=provider.get_tracer("t")
    )

    @application.post("/echo")
    async def echo(body: Body) -> int:
        return body.n

    client = TestClient(application)
    assert client.post("/echo", json={"n": "my secret"}).status_code == 422
    [span] = spans.get_finished_spans()
    assert "my secret" not in span.to_json()
