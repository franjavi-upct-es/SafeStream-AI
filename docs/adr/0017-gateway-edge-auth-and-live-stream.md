# ADR-0017: One public edge: API keys in PostgreSQL, Redis limits, live stream in the gateway

- **Status:** Accepted (2026-12-26)
- **Date:** 2026-11-22
- **Related:** ADR-0005, ADR-0016, ADR-0018; ARCHITECTURE.md §4, §8, §10;
  `services/api-gateway`, `safestream_db.clients`, `safestream_common.fanout`

## Context

Phase 4 asks for ingestion, decision lookup, an `api_clients` table, Redis rate
limiting and `WS /ws/stream` with Redis fan-out. ARCHITECTURE.md listed an
`audit-service` and a `websocket-gateway` as separate services. Each extra
public service needs its own authentication, rate limiting, TLS and CORS story,
and the stream needs the same API keys as the REST API.

## Decision

**The api-gateway is the only public service.** It serves the REST API and
`WS /ws/stream`, and records reviews (ADR-0018). The planned `audit-service` and
`websocket-gateway` are modules of the gateway, not separate deployables. Their
state lives in PostgreSQL, Kafka and Redis, not in process memory, so they can
be split out later without changing any contract.

**API clients in PostgreSQL.** `api_clients` stores name, SHA-256 of the key,
scopes (`ingest`, `read`, `audit`, `admin`), an optional reviewer role
(`viewer`, `auditor`, `supervisor`, `admin`), a per-minute limit, an expiry and
a revocation time:

- keys are random 256-bit tokens with an `ssk_` prefix, shown once;
- the `audit` scope requires a reviewer role, enforced by a check constraint;
- the application role may only `UPDATE (revoked_at)`, so a key's scopes, role
  and limit never change silently;
- `make api-key`, `make api-keys` and `make api-key-revoke` wrap the CLI;
- the gateway caches lookups (hits and misses) for 30 s
  (`GATEWAY_AUTH_CACHE_TTL_S`), so a revoked key stops working within that
  delay. The static `GATEWAY_API_KEYS` of Phase 3 is removed.

**Rate limits in Redis.** One-minute fixed windows per client, using `INCR` +
`PEXPIRE NX` in one transaction. They are shared by every replica. Responses
carry `X-RateLimit-*`; a 429 carries `Retry-After`. If Redis is unreachable the
gateway serves without limits by default (`GATEWAY_RATE_LIMIT_FAIL_OPEN=true`),
because Redis holds no system-of-record data (ADR-0005); `false` answers 503
instead.

**Live fan-out.**

- decision-engine publishes each new verdict on the Redis channel
  `<prefix>:decisions`: identifiers, verdict and a 280-character preview. It is
  best effort and never blocks a decision.
- The gateway publishes each review on `<prefix>:reviews`, with roles only and
  never reviewer ids.
- Every gateway replica runs one subscriber (`Hub`) and copies messages into a
  bounded queue per connection.
- Pub/sub is at-most-once, so clients reload the REST queue after a reconnect.

**WebSocket rules.**

- The key travels in the first frame (`{"type":"auth","api_key":...}`), never in
  the URL.
- The `Origin` header must be in `GATEWAY_ALLOWED_ORIGINS`, to stop cross-site
  WebSocket hijacking.
- The `read` scope is required, and opening a connection counts against the rate
  limit.
- At most `GATEWAY_WS_MAX_CONNECTIONS_PER_CLIENT` (5) connections per key.
- A client whose queue overflows is disconnected (1013) instead of slowing the
  others.
- Idle connections get a ping every 20 s.

**Readiness** of the gateway is PostgreSQL (needed for every authenticated call)
and Kafka. Redis, Qdrant and the internal worker endpoints are reported on
`/status`; their absence degrades features without making the gateway unready.

## Consequences

- One place to put TLS, CORS and authentication; the UI talks to one origin.
- The gateway carries more code: separate modules and in-memory test services
  keep it reviewable, and 90+ unit tests cover it.
- Fixed windows allow a burst of up to twice the limit at a window boundary.
- Revocation is not instant (cache TTL). Set the TTL to 0 to trade database load
  for immediacy.

## Alternatives considered

- **Separate websocket-gateway and audit-service:** cleaner scaling, but
  duplicated auth and limits, and more moving parts for Phase 4 with no load
  that needs them.
- **WebSocket replicas consuming `content.decisions` directly:** no Redis hop,
  but one consumer group per replica and offset handling (ADR-0005).
- **Sliding-window or token-bucket limits (Lua):** smoother, but needs Lua in
  Redis and in the test double, for a precision Phase 4 does not need.
- **Keys in the query string for WebSockets:** simplest for browsers, but keys
  end up in proxy and access logs.
