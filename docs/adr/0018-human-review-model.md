# ADR-0018: Append-only human reviews with linear history

- **Status:** Accepted (2026-12-26)
- **Date:** 2026-11-22
- **Related:** ADR-0014, ADR-0015, ADR-0016, ADR-0017; ARCHITECTURE.md §5, §7,
  §8; `safestream_db.audit`, `safestream_db.content`, `api_gateway.reviews`,
  `shared/schemas/audit_event.schema.json`

## Context

Phase 4 lets auditors review, resolve and search. Machine decisions are
immutable (ADR-0015), and the audit trail must show who changed what and why
(DSA-style auditability). Auditors also need the content itself, which decisions
do not carry, and several auditors work the same queue at once.

## Decision

**Content for auditors.** decision-engine, which already consumes `content.raw`,
stores each revision in `content_events`: text, or the media reference for
images, plus source and metadata. The table is insert-only. The gateway reads
text from it and serves images from MinIO through
`GET /v1/media/{decision_event_id}`, sandboxed and only from the raw-media
bucket. Qdrant still never holds the text (ADR-0016). Retention and PII
redaction are a deployment policy, implemented as a Phase 5 job.

**Reviews are append-only.**

- Each review is an `audit_event` (schema 1.0, unchanged): `confirm`, `overturn`
  (with a `final_decision`) or `escalate`, plus the reviewer's opaque id (the
  API client id) and role, and an optional note.
- `audit_reviews` stores it together with `previous_review_id`, the review it
  follows.
- Corrections are new reviews; nothing is updated or deleted.

**Linear history, so concurrent auditors cannot both win.**

- A unique constraint on `(decision_event_id, previous_review_id)`, plus a
  partial unique index for the first review, lets exactly one review follow any
  given state.
- A client sends `expected_review_id` (the latest review it saw). A stale view
  gets 409 with the current decision, and the UI shows it.
- Clients may also send `review_id`, so retrying the same review is idempotent.

**State and verdict in force.**

- A decision's review state comes from its latest review: `unreviewed`,
  `escalated`, `confirmed` or `overturned`.
- The verdict in force (`effective_decision`) is the `final_decision` of the
  latest overturn, else the machine verdict.
- `decisions` never changes.

**Who may do what** (`api_gateway.reviews.check_review`, mirrored in the UI):

- Auditors make first-line calls on unreviewed items: confirm, overturn, or
  escalate to a supervisor.
- Supervisors (and admins) resolve escalations and may revisit any closed
  review; they do not escalate.
- Viewers read only.
- An overturn must change the verdict in force.
- `review_required` is not a final verdict a human can confirm. It is resolved
  by overturning to `allow` or `block`, or escalated.

**Publishing.** The gateway publishes the `audit_event` to `content.audit`
inside the review's database transaction: if Kafka refuses, nothing is stored. A
crash after the publish and before the commit can leave an event without a row.
The client's retry then stores the row under the same `review_id`, so consumers
must treat `content.audit` as at-least-once.

**Reviews feed the vector store.** embedding-worker follows `content.audit`:

- an overturn replaces the `decision` on the item's Qdrant point;
- a confirm or an overturn marks the point `reviewed`, after which a redelivered
  machine verdict no longer changes it.

Neighbours used by the semantic override (ADR-0015) therefore reflect human
judgement, which closes the feedback-loop risk noted in ADR-0016.

## Consequences

- The audit trail is complete and ordered per decision, and stays queryable with
  plain SQL (`GET /v1/reviews`).
- Auditors working the same item see a clear conflict instead of silently
  overwriting each other.
- Storing content brings retention duties to PostgreSQL. Until the Phase 5 job
  exists, deployments must purge `content_events` themselves.
- The reviewer id is the API key's client id: keys must be personal for the
  trail to name a person. Phase 5 SSO replaces this.

## Alternatives considered

- **Mutable review status on `decisions`:** simpler queries, but loses history
  and breaks the immutability of verdicts.
- **Last-writer-wins reviews:** no conflict handling; two auditors could
  silently contradict each other.
- **Allowing "confirm review_required":** leaves items with no final verdict
  after a human looked at them.
- **A transactional outbox table for `content.audit`:** exactly-once
  publication, at the cost of a relay process. Revisit if audit consumers appear
  that cannot deduplicate by `event_id`.
