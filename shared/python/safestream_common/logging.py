# shared/python/safestream_common/logging.py
"""Structured JSON logging (rule 10).

One JSON object per line on stdout, for both structlog loggers and stdlib
loggers (uvicorn, aiokafka, ...), so Loki ingests a single format. Every line
carries `service`, `level`, `logger`, `timestamp` and, inside an active span,
`trace_id` / `span_id` for log-to-trace correlation in Grafana.
"""

from __future__ import annotations

import logging
import sys
from typing import Any, TextIO

import structlog
from opentelemetry import trace
from structlog.types import EventDict, Processor, WrappedLogger


def add_trace_context(
    _logger: WrappedLogger, _method: str, event_dict: EventDict
) -> EventDict:
    """Attach the current OpenTelemetry trace and span ids, when any."""
    ctx = trace.get_current_span().get_span_context()
    if ctx.is_valid:
        event_dict["trace_id"] = format(ctx.trace_id, "032x")
        event_dict["span_id"] = format(ctx.span_id, "016x")
    return event_dict


# Extras some libraries attach for terminal rendering; noise in JSON logs.
_DROPPED_KEYS = ("color_message",)


def drop_terminal_extras(
    _logger: WrappedLogger, _method: str, event_dict: EventDict
) -> EventDict:
    """Remove fields meant for coloured consoles (e.g. uvicorn's)."""
    for key in _DROPPED_KEYS:
        event_dict.pop(key, None)
    return event_dict


def _service_adder(service_name: str) -> Processor:
    def add_service(
        _logger: WrappedLogger, _method: str, event_dict: EventDict
    ) -> EventDict:
        event_dict.setdefault("service", service_name)
        return event_dict

    return add_service


def _shared_processors(service_name: str) -> list[Processor]:
    return [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        _service_adder(service_name),
        add_trace_context,
    ]


def json_formatter(service_name: str) -> logging.Formatter:
    """Renders structlog and stdlib records alike as one JSON line."""
    return structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=[
            *_shared_processors(service_name),
            structlog.stdlib.ExtraAdder(),
            drop_terminal_extras,
        ],
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
    )


def configure_logging(
    service_name: str, level: str = "INFO", *, stream: TextIO | None = None
) -> None:
    """Route structlog and stdlib logging to JSON lines on `stream`.

    Safe to call more than once (tests, reloads): handlers are replaced, not
    stacked.
    """
    numeric_level = logging.getLevelNamesMapping().get(level.upper())
    if numeric_level is None:
        raise ValueError(f"unknown log level: {level!r}")

    structlog.configure(
        processors=[
            *_shared_processors(service_name),
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=False,
    )

    handler = logging.StreamHandler(
        stream if stream is not None else sys.stdout
    )
    handler.setFormatter(json_formatter(service_name))

    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(numeric_level)
    # Libraries also warn through `warnings` (printed raw to stderr by
    # default); route them through logging so they are JSON too (rule 10).
    # Re-arm on every call: something else (e.g. a test runner) may have
    # restored `warnings.showwarning` while logging still believes it owns it.
    logging.captureWarnings(False)
    logging.captureWarnings(True)

    # Uvicorn installs its own handlers; let records propagate to root instead.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        lib_logger = logging.getLogger(name)
        lib_logger.handlers = []
        lib_logger.propagate = True


def get_logger(
    name: str, **initial_values: Any
) -> structlog.stdlib.BoundLogger:
    """Return a structlog logger bound to `name` and optional context."""
    logger: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(name)
    return logger.bind(**initial_values) if initial_values else logger
