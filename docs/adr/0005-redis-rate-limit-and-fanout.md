# ADR-0005: Use Redis for rate limiting and WebSocket fan-out

- **Status:** Accepted
- **Date:** 2026-10-29
- **Related:** ARCHITECTURE.md §3, §7

## Context

v1 kept rate-limit counters in process memory and broadcast WebSocket messages
from the same process that held the connections. Both break as soon as the API
or WebSocket gateway runs more than one replica.

## Decision

Use **Redis** for shared rate-limit counters, pub/sub fan-out from
`decision-engine` to `websocket-gateway` replicas, and a short-lived decision
cache.

## Consequences

- Redis holds no system-of-record data; losing it degrades but does no lose
  decisions (Kafka and PostgreSQL remain authoritative).
- Pub/sub is at-most-once; clients reconcile by re-fetching recent decisions on
  reconnect.

## Alternatives considered

- **WebSocket gateway consumes `content.decisions` directly** — viable, but each
  replica needs its own consumer group and offset handling.
