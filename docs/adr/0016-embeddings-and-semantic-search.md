# ADR-0016: Embeddings in Qdrant with a single writer; search through an early api-gateway

- **Status:** Proposed
- **Date:** 2026-11-16
- **Related:** ADR-0002, ADR-0013, ADR-0015; ARCHITECTURE.md §4, §7, §8;
  `services/embedding-worker`, `services/api-gateway`, `shared/vectors`,
  `shared/config/models.yaml`

## Context

Phase 3 asks for an embedding worker with SentenceTransformers and Qdrant
upserts, and a semantic search endpoint `GET /v1/search?q=`. The roadmap places
the API gateway, its API keys and Redis rate limiting in Phase 4. The decisions
to make: which model, what goes into Qdrant, who may write it, how queries are
embedded, and how search is exposed before Phase 4.

## Decision

**Model.** `sentence-transformers/all-MiniLM-L6-v2`, pinned to revision
`1110a243fdf4706b3f48f1d95db1a4f5529b4d41` in `models.yaml` (Apache-2.0, 384
dimensions, ~90 MB, fast on CPU). Vectors are L2-normalised, so Qdrant's cosine
score is the similarity. It is English-only; the multilingual
`paraphrase-multilingual-MiniLM-L12-v2` (also 384-d) is the documented swap,
which needs a re-index. Images are not embedded in this phase.

**Collection.** `moderated_content_embeddings`, cosine, one point per content
item (point id = `content_id`, so a new revision replaces it). Payload:
`content_id`, `idempotency_key`, `source`, `content_type`, `created_at`,
`decision` (`pending` until known), `category`, `policy_version`,
`model_version`, with keyword/datetime indexes. **The text is never stored in
Qdrant**, and search never returns it. The worker creates the collection and
refuses to start if it exists with another vector size (a model change needs a
new collection).

**Every query filters on `model_version`**, so vectors from different models are
never compared, even with equal dimensions.

**Single writer.** embedding-worker is the only service with the read-write
Qdrant key. For each text it embeds, queries the nearest _sanctioned_ items
(`decision` in `block`/`review_required`, with a category, excluding itself,
similarity ≥ `WORKER_NEIGHBOUR_MIN_SIMILARITY`, 0.80) and publishes them as
`neighbours` on `content.embedding.results` for the decision engine (ADR-0015),
then upserts its own point. A second consumer follows `content.decisions` and
copies each verdict onto its point (matched on `idempotency_key`, so an old
revision's verdict cannot overwrite a newer point). A verdict stored before the
upsert is copied at upsert time, and one that lands between the lookup and the
upsert is caught by a second lookup.

**Query embedding.** embedding-worker serves an internal `POST /v1/embed`
protected by a bearer token (`EMBEDDING_API_TOKEN`). The gateway embeds queries
there, so query and index always use the same model and version, and the gateway
image carries no ML dependencies.

**api-gateway, early.** The service is introduced now with only `GET /v1/search`
(parameters `q`, `limit`, `decision`, `source`, `min_similarity`).
Authentication uses static API keys with scopes (`ingest`, `read`, `audit`,
`admin`): the environment holds `client:scopes:sha256(key)` entries, keys are
random 256-bit tokens (`make api-key`), and search needs `read`. The gateway
uses Qdrant's **read-only** key. Its readiness only requires Qdrant to answer;
search returns 503 while embedding-worker or the collection are missing
(`/status` shows which).

**Client version.** `qdrant-client` 1.20 is pinned to the server's minor
version, so the Qdrant image moves from v1.13.6 to v1.20.0.

## Consequences

- Phase 4 extends this gateway (ingestion, decision lookup, Redis rate limiting,
  an `api_clients` table with rotation) rather than creating it.
- Near-duplicates of sanctioned content are flagged even when the classifier
  misses them; the policy decides how far that escalates.
- Neighbour verdicts are machine verdicts until Phase 4 adds human review; a
  wrong block can propagate to its near-duplicates. Using reviewed outcomes as
  the source of truth is a Phase 4/5 follow-up.
- Existing local Qdrant volumes must be recreated (`make clean`) for the server
  upgrade and whenever the embedding model changes dimension.

## Alternatives considered

- **Embedding queries inside the gateway:** duplicates a ~2 GB ML image and
  risks a model drift between query and index.
- **Storing the text in the payload:** convenient for display, but turns the
  vector store into a second copy of user content with its own retention and PII
  obligations.
- **Waiting for Phase 4 to expose search:** the Phase 3 exit criterion needs
  search to return Qdrant results through the API.
- **Plain REST over httpx instead of qdrant-client:** fewer dependencies, but we
  would re-implement the typed filter and query models.
