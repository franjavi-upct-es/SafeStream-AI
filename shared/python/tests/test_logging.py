# shared/python/tests/test_logging.py
"""Logs are one JSON object per line, with service and trace correlation."""

import io
import json
import logging
from collections.abc import Iterator
from typing import Any

import pytest
from opentelemetry.sdk.trace import TracerProvider

from safestream_common.logging import configure_logging, get_logger


@pytest.fixture
def stream() -> Iterator[io.StringIO]:
    buf = io.StringIO()
    configure_logging("test-service", "DEBUG", stream=buf)
    yield buf
    logging.getLogger().handlers = []


def lines(buf: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in buf.getvalue().splitlines() if line]


def test_structlog_lines_are_json_with_standard_fields(
    stream: io.StringIO,
) -> None:
    get_logger("unit").info("event_published", topic="content.raw", count=3)

    [record] = lines(stream)
    assert record["event"] == "event_published"
    assert record["topic"] == "content.raw"
    assert record["count"] == 3
    assert record["level"] == "info"
    assert record["logger"] == "unit"
    assert record["service"] == "test-service"
    assert record["timestamp"].endswith("Z")
    assert "trace_id" not in record


def test_stdlib_loggers_are_rendered_as_json(stream: io.StringIO) -> None:
    logging.getLogger("aiokafka").warning("broker %s unreachable", "redpanda")

    [record] = lines(stream)
    assert record["event"] == "broker redpanda unreachable"
    assert record["level"] == "warning"
    assert record["service"] == "test-service"


def test_trace_ids_are_attached_inside_a_span(
    stream: io.StringIO, tracer_provider: TracerProvider
) -> None:
    tracer = tracer_provider.get_tracer("t")
    with tracer.start_as_current_span("work") as span:
        get_logger("unit").info("inside")
        ctx = span.get_span_context()

    [record] = lines(stream)
    assert record["trace_id"] == format(ctx.trace_id, "032x")
    assert record["span_id"] == format(ctx.span_id, "016x")


def test_bound_context_is_included(stream: io.StringIO) -> None:
    get_logger("unit", content_id="abc").info("bound")
    assert lines(stream)[0]["content_id"] == "abc"


def test_exceptions_are_serialized(stream: io.StringIO) -> None:
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        get_logger("unit").exception("failed")

    [record] = lines(stream)
    assert "RuntimeError: boom" in record["exception"]


def test_level_filtering(stream: io.StringIO) -> None:
    configure_logging("test-service", "WARNING", stream=stream)
    get_logger("unit").info("hidden")
    get_logger("unit").warning("shown")
    assert [r["event"] for r in lines(stream)] == ["shown"]


def test_reconfiguring_does_not_duplicate_handlers(
    stream: io.StringIO,
) -> None:
    configure_logging("test-service", "INFO", stream=stream)
    get_logger("unit").info("once")
    assert len(lines(stream)) == 1


def test_unknown_level_is_rejected() -> None:
    with pytest.raises(ValueError):
        configure_logging("x", "LOUD")


def test_terminal_only_extras_are_dropped(stream: io.StringIO) -> None:
    logging.getLogger("uvicorn.error").info(
        "running", extra={"color_message": "\x1b[1mrunning\x1b[0m"}
    )
    [record] = lines(stream)
    assert record["event"] == "running"
    assert "color_message" not in record


def test_python_warnings_become_json_records(stream: io.StringIO) -> None:
    import warnings

    # pytest records warnings itself, so call the hook that
    # logging.captureWarnings(True) installed, as Python would.
    warnings.showwarning(
        UserWarning("unauthenticated hub request"), UserWarning, "hub.py", 1
    )

    [record] = lines(stream)
    assert record["logger"] == "py.warnings"
    assert record["level"] == "warning"
    assert "unauthenticated hub request" in record["event"]
