# ADR-0020: Telemetry: one OTLP endpoint, three backends, no content

- **Status:** Proposed
- **Date:** 2026-12-26
- **Related:** ADR-0006, ADR-0008; ARCHITECTURE.md §9;
  `safestream_common.telemetry`, `safestream_common.metrics`,
  `safestream_common.http`, `infra/observability`

## Context

ADR-0008 chose the backends: Tempo, Prometheus, Loki and Grafana behind an
OpenTelemetry Collector. Phase 5 has to connect every service to them without
putting moderated text into a monitoring system, and without letting telemetry
slow moderation down.

## Decision

**One call per service.** `configure_telemetry(settings)` sets up logs, traces
and metrics. All three leave over OTLP/gRPC to the Collector, which routes them.
Services know one endpoint and no backend.

- **Logs** still go to stdout as JSON. The exported record carries the same
  line, so `docker compose logs` and Loki agree. No Docker socket or log-file
  mount is needed.
- **Metrics** are declared in one module, `safestream_common.metrics`. Services
  call functions such as `metrics.decision(...)`, so names and labels cannot
  diverge between services.
- **Traces** cross Kafka in headers (since Phase 1), HTTP in `traceparent`, and
  now Redis: live messages carry the trace context, so the push to a browser is
  the last span of the trace that began at ingestion. The gateway removes that
  field before anything reaches a client.

**What never leaves a service.** Labels take few, known values: no content ids,
client names or text. Span attributes may hold content ids. Neither spans,
metrics nor logs hold text.

**FastAPI's own telemetry is off.** Recent FastAPI versions emit spans, metrics
and logs by themselves as soon as a provider is installed. That duplicated every
request span and logged validation errors, which can quote the rejected input.
`TelemetryMiddleware` replaces it.

**The public edge starts its own traces.** The gateway ignores a caller's
`traceparent`; internal endpoints honour it. Probes are not traced.

**Failure.** If the Collector is down, exporters drop data after a bounded
queue. Nothing waits for them.

**The stack is a Compose profile**, `observability`. `make observability` starts
it and turns export on. The dashboards are JSON files in the repository,
provisioned read-only.

## Consequences

- One item can be followed from the API call to the reviewer's screen in Tempo,
  and from any log line to its trace.
- The Collector, Tempo and Loki images contain only their binary, so Compose
  cannot probe them. `make health` asks for their readiness from the Grafana
  container instead.
- Alerts are evaluated and shown, but nobody is paged: routing them is left to
  the deployment.
- The profile needs about 1.5 GB of memory on top of the stack.

## Alternatives considered

- **Prometheus scraping every service:** a port, a path and a scrape entry per
  service, and a second way out for telemetry.
- **Promtail or the Docker log driver for logs:** needs the Docker socket, which
  is root on the host.
- **Auto-instrumentation packages:** more dependencies and attributes we would
  then have to filter, such as raw paths and query strings.
