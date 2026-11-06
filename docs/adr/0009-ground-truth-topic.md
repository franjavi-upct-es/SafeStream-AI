# ADR-0009: Publish dataset ground truth on a dedicated topic

- **Status:** Proposed
- **Date:** 2026-11-06
- **Related:** ARCHITECTURE.md §5; `shared/schemas/ground_truth.schema.json`

## Context

The Jigsaw dataset carries six labels per comment (`toxic`, `server_toxic`,
`obscene`, `threat`, `insult`, `identity_hate`). MLOps analytics needs them to
compute false-positive/negative rates and confusion matrices. v1 carried them
inside the content event, so every consumer, including the models' input path,
could read them. Labels in the inference input are a leakage risk and would not
exist for real customer traffic.

## Decision

`ingestion-producer` publishes labels, when the source has them, as a separate
`ground_truth` event on **`content.ground_truth`**, keyed by the same
`content_id`. Only MLOps analytics consumes this topic. `content.raw` never
carries labels.

## Consequences

- Adds one topic to ARCHITECTURE.md §5 and to `init-topics.sh`.
- Analytics joins decisions and labels by `content_id`.
- The same topic can later carry human-review outcomes used as labels.

## Alternatives considered

- **Labels in `payload.metadata`** — simplest, but leaks labels to workers.
- **Producer writes labels straight to PostgreSQL** — couples the producer to
  the database schema.
