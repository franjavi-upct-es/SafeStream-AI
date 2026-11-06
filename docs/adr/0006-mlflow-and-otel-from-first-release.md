# ADR-0006: Use MLflow and OpenTelemetry from the first v2 release

- **Status:** Accepted
- **Date:** 2026-11-04
- **Related:** ARCHITECTURE.md §9; project rule 10

## Context

Retrofitting tracing and model lineage after services exist is costly and leaves
gaps (v1 added OpenTelemetry late, behind a flag).

## Decision

Every service initializes OpenTelemetry through `safestream_common.tracing` from
its first commit, and every model a worker loads is resolved trough the
**MLflow** registry. Trace context crosses Kafka through W3C `traceparent`
message headers.

## Consequences

- Logs include `trace_id` / `span_id`, so logs and traces can be joined.
- Workers record the registry model version in every result.
- When tracing is disabled, services still create spans locally (no export), so
  code paths do not diverge.

## Alternatives considered

- **Add observability in Phase 5 only** — rejected, see Context.
