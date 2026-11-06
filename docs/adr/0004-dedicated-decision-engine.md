# ADR-0004: A dedicated decision engine is the only writer of verdicts

- **Status:** Accepted
- **Date:** 2026-10-29
- **Related:** ARCHITECTURE.md §4, §6; project rule 4

## Context

In v1 the inference worker computed and published the verdict itself. With
separate NLP, CV and embedding workers, letting each publish verdicts would
produce conflicting outcomes and make policy changes impossible to audit.

## Decision

Workers publish **model results only** (`content.*.results`). `decision-engine`
joins results by `content_id`, applies the versioned policy and is the **only**
producer to `content.decisions`.

## Consequences

- Every decisions records model versions, thresholds, scores and
  `policy_version`, so it can be reproduced.
- Missing results after a configurable timeout yield `review_required`.
- Topic ACLs in production should enforce the single-writer rule.

## Alternatives considered

- **Workers emit verdicts, consumers reconciles** — pushes policy into every
  worker and loses a single audit point.
