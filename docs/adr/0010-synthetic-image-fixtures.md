# ADR-0010: Generate synthetic images locally; mount real datasets at runtime

- **Status:** Proposed
- **Date:** 2026-10-29
- **Related:** ROADMAP.md Phase 1; project rule 2

## Context

The producer must emit image events in Phase 1, but rule 2 forbids committing
datasets, and public moderation image datasets carry licensing and content
restrictions that make them unsuitable to ship with the repository.

## Decision

`ingestion-producer` has two image sources:

1. **synthetic** (default): generates benign images at runtime (geometric
   shapes, noise, text overlays), so the pipeline works with no downloads.
2. **directory**: reads images from a directory mounted into the container (path
   from environment config). The dataset is never committed.

Both upload to the `raw-media` bucket before publishing `content.raw`.

## Consequences

- CI and local runs need no external data.
- Synthetic images exercise plumbing only; model quality is evaluated on a real
  dataset outside the repository (MLflow tracks which one).

## Alternatives considered

- **Commit a small public sample** — violates rule 2 and raises licensing
  questions.
- **Download a dataset at container start** — slow, network-dependent and still
  a licensing question.
