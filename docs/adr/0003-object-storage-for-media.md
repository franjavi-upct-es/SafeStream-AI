# ADR-0003: Store media in MinIO / S3, never in Kafka or PostgreSQL

- **Status:** Accepted
- **Date:** 2026-11-04
- **Related:** ARCHITECTURE.md §3, §7

## Context

Images are large compared with Kafka's default message size and would bloat
PostgreSQL. Quarantined media also needs its own retention and access policy.

## Decision

Media bytes live in object storage: **MinIO** locally, **S3** in production.
Events carry only a reference (`payload.media_ref = s3://bucket/key`). Buckets:
`raw-media`, `quarantine`, `exports`.

## Consequences

- Producers upload first, then publish the event (no dangling references).
- `cv-worker` fetches by reference; credentials come from environment config.
- Retention and lifecycle rules are configured per bucket.

## Alternatives considered

- **Base64 in Kafka messages** — breaks size limits and makes replay expensive.
- **PostgreSQL `bytea`** — couples media retention to the metadata database.
