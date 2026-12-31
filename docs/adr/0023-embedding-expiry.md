# ADR-0023: Embeddings expire with their text, unless they are sanctioned

- **Status:** Accepted (2026-12-30)
- **Date:** 2026-12-30
- **Related:** ADR-0016, ADR-0018; amends ADR-0022 (retention); ARCHITECTURE.md
  §7; `safestream_vectors.store.VectorStore.expire`

## Context

ADR-0022 deletes text after 30 days but left its embedding in Qdrant for ever.
An embedding holds no words, yet it says something about the text it came from,
so keeping one after the text is gone defeats part of the purpose.

The semantic override (ADR-0016) needs some of them: it compares every new text
with items that were blocked or sent to review, so that a reworded copy of a
known item does not slip through.

## Decision

embedding-worker deletes the points that are older than `RETENTION_CONTENT_DAYS`
and are **not** sanctioned, every `EMBEDDING_RETENTION_INTERVAL_S` seconds and
at every start.

| Verdict in force           | After `RETENTION_CONTENT_DAYS` |
| -------------------------- | ------------------------------ |
| `allow`                    | deleted                        |
| `pending` (never decided)  | deleted                        |
| `block`, `review_required` | kept                           |

- The verdict in force counts, so a review moves an item from one group to the
  other: an item overturned to `allow` goes with the next run.
- Age is counted from `created_at`, the time the content was submitted.
- The job lives in embedding-worker because it is the only service that may
  write to Qdrant. No new key or permission is needed.
- There is one setting for text, images and embeddings, so they cannot drift
  apart.

## Consequences

- Semantic search finds allowed content from the last 30 days only.
- Embeddings of sanctioned items have no expiry. That is the price of
  recognising repeats, and it is listed in `docs/security-checklist.md`.
- An item that stays in `review_required` because nobody judged it also stays in
  the index, and similar texts keep being escalated because of it.
- If the job stops, the alert `RetentionIsNotRunning` fires.

## Alternatives considered

- **Delete everything after 30 days:** an offender could repeat a blocked text a
  month later and the override would not notice.
- **Give sanctioned items a longer limit instead of none:** possible later with
  one more setting; there is no evidence yet for a number.
- **Run it from mlops-worker with the other retention jobs:** it would need the
  read-write Qdrant key and break the single-writer rule.
