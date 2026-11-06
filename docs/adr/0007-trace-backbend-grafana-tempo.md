# ADR-0007: Remove the v1 code base instead of migrating it in place

- **Status:** Accepted
- **Date:** 2026-11-04
- **Related:** ROADMAP.md Phase 1

## Context

v1 is a monolithic `inference` service (API, worker and verdict logic in one
image), a `producer` and a `dashboard`. Its worker publishes verdicts (violates
project rule 4), its topic names and event shape differ from the v2 contracts,
and its compose file uses hard-coded credential defaults (rule 1). Keeping it
running under a `legacy` profile was considered so a demo stays available during
Phase 1-3.

## Decision

Delete all v1 code (`service/inference`, `services/producer`,
`services/dashboard`, the v1 `docker-compose.yml`, `.env.example` and
`infra/otel-collector.yaml`) at the start of Phase 1. The v1 tree remains
reachable through git history; the maintainer can tag the last v1 commit
([`55d17b2`](https://github.com/franjavi-upct-es/SafeStream-AI/tree/55d17b29499b93712b33a7a082124a3cd0b4a387))
as `v1.0.0` before merging.

## Consequences

- No end-to-end demo until Phase 3 delivers `decision-engine`.
- v2 services are written fresh against the v2 contracts. Reusable ideas from v1
  (health endpoints, DLQ handling, the debugging notes in the hardening round)
  are carried over deliberately, not copied wholesale.
- The UI is rebuilt under `ui/` in Phase 4.

## Alternatives considered

- **Keep v1 under a `legacy` compose profile until Phase 3** — keeps a demo but
  drags rule violations and a second topic set through three phases.
