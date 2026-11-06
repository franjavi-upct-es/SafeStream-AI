# ADR-0008: Use Grafana Tempo as the trace backend

- **Status:** Accepted
- **Date:** 2026-11-05
- **Related:** ARCHITECTURE.md §3, §9; ADR-0006

## Context

The locked stack names OpenTelemetry, Prometheus, Grafana and Loki, but no store
for traces. v1 exported traces to Jagger, which has its own UI separate from
Grafana.

## Decision

Services export OTLP to an **OpenTelemetry Collector**, which forwards traces to
**Grafana Tempo**, metrics to Prometheus and logs to Loki. Grafana is the single
UI; trace-to-log correlation uses the `trace_id` field in JSON logs.

## Consequences

- Services only know the Collector's OTLP endpoint (env-configured); the backend
  can change without touching service code.
- The `observability` compose profile adds `otel-collector`, `tempo`,
  `prometheus`, `loki` and `grafana` (wired in Phase 5).
- Local Tempo uses filesystem storage; production uses object storage (S3).

## Alternatives considered

- **Jaeger** — mature, but adds a second UI and no native log correlation in
  Grafana.
- **No trace store until Phase 5** — traces would be emitted but unviewable
  during Phases 1-4.
