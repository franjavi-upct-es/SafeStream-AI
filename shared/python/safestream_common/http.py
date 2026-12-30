# shared/python/safestream_common/http.py
"""ASGI middleware giving every HTTP surface the same span and metrics."""

import time
from typing import Any

from opentelemetry import context as otel_context
from opentelemetry import propagate, trace
from opentelemetry.trace import SpanKind, Status, StatusCode, Tracer
from starlette.types import ASGIApp, Receive, Scope, Send

from safestream_common import metrics

# For `FastAPI(telemetry=...)`. FastAPI emits telemetry of its own once an
# OpenTelemetry provider is installed: a second span per request, the raw
# path, and log records with exception and validation messages, which can
# quote what a user sent. `TelemetryMiddleware` replaces it (ADR-0020).
NATIVE_TELEMETRY_OFF: Any = {"tracing": False, "metrics": False, "logs": False}

# Probed every few seconds; a span and a sample for each would only be noise.
PROBE_PATHS = frozenset({"/healthz", "/readyz"})


class TelemetryMiddleware:
    """One server span and one latency sample per HTTP request.

    Both use the route template (`/v1/decisions/{content_id}`), never the raw
    path, so ids do not multiply metric series. `trust_parent` continues the
    caller's trace: on for internal endpoints, off for the public gateway,
    where a stranger must not choose our trace ids or sampling.
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        tracer_name: str,
        trust_parent: bool = True,
        tracer: Tracer | None = None,
    ) -> None:
        self._app = app
        self._tracer_name = tracer_name
        self._trust_parent = trust_parent
        self._tracer = tracer

    async def __call__(
        self, scope: Scope, receive: Receive, send: Send
    ) -> None:
        if scope["type"] != "http" or scope["path"] in PROBE_PATHS:
            await self._app(scope, receive, send)
            return
        tracer = self._tracer or trace.get_tracer(self._tracer_name)
        parent = otel_context.Context()
        if self._trust_parent:
            carrier = {
                k.decode("latin-1").lower(): v.decode("latin-1")
                for k, v in scope.get("headers", ())
            }
            parent = propagate.extract(carrier)
        method = scope["method"]
        status = 500

        async def capture(message: Any) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        started = time.perf_counter()
        with tracer.start_as_current_span(
            method, context=parent, kind=SpanKind.SERVER
        ) as span:
            try:
                await self._app(scope, receive, capture)
            finally:
                # Unmatched paths share one label: scanners probe thousands.
                template = getattr(scope.get("route"), "path", "unmatched")
                span.update_name(f"{method} {template}")
                span.set_attribute("http.request.method", method)
                span.set_attribute("http.route", template)
                span.set_attribute("http.response.status_code", status)
                if status >= 500:
                    span.set_status(Status(StatusCode.ERROR))
                metrics.http_request(
                    method, template, status, time.perf_counter() - started
                )
