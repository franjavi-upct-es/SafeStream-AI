# ADR-0014: At-least-once consumers, Postgres-backed idempotency, immutable results

- **Status:** Proposed
- **Date:** 2026-11-14
- **Related:** project rules 4, 6, 7; ARCHITECTURE.md §5, §7;
  `safestream_common.consumer`, `safestream_common.inference`, `safestream_db`

## Context

Rule 6 requires idempotency, retries and a DLQ on every consumer. Phase 2 also
requires persisting raw model results in PostgreSQL. Kafka delivers
at-least-once unless transactions are used end to end, and inference is
expensive, so a redelivered event should not be scored twice.

## Decision

**Delivery.** Every consumer is a `ContractConsumer`: manual offset commits
after the whole batch is handled or dead-lettered; at-least-once delivery.

**Failure handling.**

| Failure                                                                     | Action                                                                         |
| --------------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| Undecodable bytes, schema violation, unexpected `schema` header             | DLQ at once (`deserialization`, `schema_validation`, `unexpected_schema`)      |
| `PermanentError` from the handler (e.g. `media_not_found`, `invalid_image`) | DLQ at once with its error type                                                |
| Any other exception                                                         | Retry with exponential backoff and full jitter; then DLQ (`retries_exhausted`) |
| DLQ publish fails after its own retries                                     | Stop the loop without committing; the batch is replayed                        |

DLQ envelopes keep the original key, value and headers (base64), service,
consumer group, topic/partition/offset and attempts.

**Idempotency and persistence.** Workers write their own results to
`model_results`, whose unique `(idempotency_key, worker)` constraint is the
deduplication store:

1. look up `(idempotency_key, worker)`; on a hit, re-publish the stored result
   without running the model;
2. otherwise infer, `INSERT … ON CONFLICT DO NOTHING`, and publish whichever row
   is stored (ours, or a concurrent replica's).

A crash between insert and publish is repaired by the replay. Downstream
consumers deduplicate results on the same key.

**Immutability and access.** Services connect as an application role that may
only `SELECT` and `INSERT` (no `UPDATE`, `DELETE`, DDL). The `db-migrate` job
(Alembic, owner credentials, advisory lock) maintains schema and role.

**Rule 4.** The shared `InferenceHandler` refuses to target `content.decisions`;
workers can only publish `model_result` events.

## Consequences

- Exactly-once _effects_ (one stored result, one model run) without Kafka
  transactions; result messages may be published more than once.
- The database is on the hot path of every worker; its readiness gates the
  worker's readiness.
- Corrections to a result are new rows from a new content version, never edits,
  which suits DSA-style audit trails.
- Replaying the DLQ is safe: already-scored events are re-published, not
  re-scored.

## Alternatives considered

- **Redis `SET NX` with TTL for deduplication:** fast, but not durable and not
  auditable; duplicates reappear after the TTL.
- **Kafka transactions (exactly-once):** limited aiokafka support, and still
  needs a durable store for results.
- **A separate result-persister service:** an extra hop and service, and
  deduplication would happen after inference, not before.
