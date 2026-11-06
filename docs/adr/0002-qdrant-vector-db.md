# ADR-0002: Use Qdrant as the vector database

- **Status:** Accepted
- **Date:** 2026-11-04
- **Related:** ARCHITECTURE.md §3, §7

## Context

Semantic search and the semantic-similarity override in the decision policy need
filtered nearest-neighbour search over moderated content (filter by category,
decision, source, policy version).

## Decision

Use **Qdrant** for all embeddings. ChromaDB is excluded, including from
development, so that local and production behaviour match.

## Consequences

- Collection `moderated_content_embeddings` with payload indexes on the fields
  listed in ARCHITECTURE.md §7.
- Only `embedding_worker` writes to Qdrant; read access goes trough the semantic
  search API.

## Alternatives considered

- **ChromaDB** — simpler, but weaker payload filtering and less mature for
  production deployment.
- **pqvector:** — keeps one datastore, but filtering ANN performance and
  operational tooling were weaker for our access pattern.
