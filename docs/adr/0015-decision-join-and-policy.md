# ADR-0015: Decision engine joins in PostgreSQL; versioned, hash-checked policy

- **Status:** Proposed
- **Date:** 2026-11-16
- **Related:** ADR-0004, ADR-0014; project rules 4, 6; ARCHITECTURE.md §4, §6,
  §7; `services/decision-engine`, `shared/config/policies.yaml`,
  `safestream_db.decisions`

## Context

Phase 3 needs one final verdict per content revision, built from the results of
several workers, with the policy version and model versions stored so the
verdict can be reproduced and policy changes audited. ADR-0004 fixed _who_
decides; open questions were _when_ the engine decides, _how_ it combines scores
and similar items, and _where_ the join state lives.

## Decision

**Required workers and timeout.** `policies.yaml` lists the workers a content
type needs: text waits for `nlp` and `embedding`, images for `cv`. When every
required result is stored the engine decides at once; otherwise it decides at
`result_timeout_ms` (5 s) with `review_required` / `incomplete_results`,
recording `missing_workers` and keeping the scores it has. A result that arrives
after the verdict is logged and ignored: verdicts are never revised by late data
(a new content revision is the way to re-moderate).

**Scores.** Scores of all present workers are merged per category (highest
wins). Each category is placed in a band (`allow`, `review_required`, `block`)
by its own thresholds (`category_thresholds`, falling back to the global
`thresholds`); the most severe band wins, ties broken by score and then by
category name, so the result is deterministic. Thresholds are inclusive
(`score >= block` blocks).

**Semantic override.** The embedding result carries the nearest
already-sanctioned items (`neighbours`). If one is at least
`semantic_override.min_similarity` similar, the verdict may be _raised_, never
lowered: to `block` when the neighbour was blocked in one of `block_categories`,
otherwise to `review_required`. The match is stored in `semantic_match` with
`reason = semantic_override`.

**State in PostgreSQL, not memory.** Each consumed event (content or result)
records the revision in `pending_decisions` with a deadline
(`INSERT … ON CONFLICT DO NOTHING`) and then reads all stored results from
`model_results`, which workers write before publishing (ADR-0014). Because the
database is the source of truth:

- results may arrive before the content event; the worker implies the content
  type;
- any replica can decide any item, and restarts lose nothing;
- `decisions` is unique per `idempotency_key`; concurrent deciders store one
  verdict and everyone publishes the stored row, so redeliveries republish the
  same `event_id`;
- a sweeper claims expired pending rows with `FOR UPDATE SKIP LOCKED` and moves
  the deadline forward as a lease, so replicas never decide the same timeout
  twice, and a crashed claimer's rows expire again. A stored-but-unpublished
  verdict (crash between the two) is found and published by the sweeper.

`pending_decisions` is therefore the one table the application role may
`UPDATE`/`DELETE` (an amendment to ADR-0014's insert-only rule); it holds work
in progress, never results or verdicts.

**Policy versioning.** At start-up the engine registers its policy in
`policy_versions`: version, SHA-256 of the canonical JSON form (comments and
formatting do not count) and the full policy. If the version exists with a
different hash, the engine refuses to start: a policy cannot change without a
new version. Every decision references its policy version (foreign key) and
stores thresholds, scores and model versions, so `reproduce()` can recompute it
from stored rows; the integration tests do this for every sampled item.

## Consequences

- Three to four small queries per consumed event; fine at the target rates (one
  engine replica at ~16 % of a core at 5 events/s locally) and easy to batch
  later if needed.
- During start-up, or while a worker is down, items fail safe to
  `review_required` after the timeout instead of waiting forever.
- Changing thresholds means a new `version`; old decisions stay reproducible
  because their policy row is kept.
- The decision is a pure function (`decision_engine.policy.decide`) with no I/O
  or clock, which keeps it exhaustively unit-testable.

## Alternatives considered

- **In-memory join (or Kafka Streams-style windowed join):** lower latency, but
  state is lost on restart, replicas must be co-partitioned, and replays need a
  state store anyway.
- **Redis for join state:** fast, but not durable or auditable, and a second
  source of truth next to `model_results`.
- **Averaging scores across workers:** dilutes a strong signal from one model;
  the most severe band is the conservative choice for moderation.
- **Letting late results revise a verdict:** verdicts would change after being
  acted on (UI, audit), which breaks the audit trail.
