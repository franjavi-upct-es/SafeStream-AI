# ADR-0001: Standardize on the Kafka API as the event backbone

- **Status:** Accepted
- **Date:** 2026-10-29
- **Related:** ARCHITECTURE.md §3, §5

## Context

v1 shipped with Kafka only, after an early design that kept RabbitMQ and Kafka
both optional. A dual-broker design doubles client code, test matrices and
operational knowledge, and RabbitMQ does not offer replayable, partitioned logs,
which DLQ replay and offline re-scoring depend on.

## Decision

All asynchronous traffic uses the Kafka protocol. Local development runs
**Redpanda** (single binary, no JVM, fast startup); production runs Apache Kafka
or a managed Kafka service (MSK / Confluent). Services depend only on the Kafka
API, never on Redpanda-specific features.

## Consequences

- One client library (`aiokafka`) wrapped by `safestream_common.kafka`.
- Partitioning by `content_id` gives per-content ordering.
- Redpanda-only admin features (e.g. `rpk`) may be used in local scripts, never
  in service code.
- Revisit if a managed offering forces a non-Kafka protocol.

## Alternatives considered

- **RabbitMQ** — no log replay; weaker fit for analytics re-reads.
- **Apache Kafka locally** — works (v1 used it) but is heavier to start and
  needs a JVM.
