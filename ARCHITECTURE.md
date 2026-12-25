# SafeStream AI Architecture — Next Version

**Version:** v2.0-next  
**Status:** Proposed baseline  
**Scope:** Local Docker Compose development, production-ready service
boundaries, omnichannel text/image moderation.

## 1. Goals and Constraints

- Real-time moderation of text and image UGC.
- Decoupled ingestion, inference, decisioning, persistence, and audit UI.
- Local-first reproducible deployment with Docker Compose.
- Production path to Kubernetes or managed services without redesign.
- DSA-friendly auditability: immutable decisions, human review records,
  retention controls.
- Target local SLO baseline: text event-to-decision p95 ≤ 800 ms; image p95 ≤
  1500 ms on CPU; WebSocket push ≤ 1 s after decision.

## 2. High-Level Architecture

```mermaid
flowchart LR
  A[Ingestion Producer / API Ingest] --> B[(Kafka / Redpanda)]
  B --> C[NLP Worker]
  B --> D[CV Worker]
  B --> E[Embedding Worker]
  C --> F[Decision Engine]
  D --> F
  E --> F
  E --> H[(Qdrant)]
  F -. content.decisions .-> E
  F --> G[(PostgreSQL)]
  F --> I[(Redis Pub/Sub)]
  I --> N[API Gateway: REST, WS /ws/stream, reviews]
  N --> G
  N -- content.raw / content.audit --> B
  B -. content.audit .-> E
  H --> N
  N -. query embedding / explain .-> E
  N -. explain .-> C
  N --> L[React UI behind nginx]
  G --> M[MLOps Analytics]
  B -. content.ground_truth .-> M
  O[(MinIO / S3)] --> D
  D --> O
  N --> O
```

## 3. Recommended Component Configuration

| Concern          | Next-version choice                                                       | Rationale                                                             |
| ---------------- | ------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| Event backbone   | Kafka API compatible: Redpanda locally, Kafka/MSK/Confluent in production | Replayable streams, partitioning, high throughput, ecosystem maturity |
| Vector DB        | Qdrant                                                                    | Strong filtering, payload indexes, production maturity                |
| Metadata DB      | PostgreSQL                                                                | Transactional audit records and relational reporting                  |
| Object storage   | MinIO locally (built from source, ADR-0012), S3 in production             | Store raw/quarantined images, not blobs in Kafka/Postgres             |
| Cache/rate limit | Redis                                                                     | API rate limiting, WebSocket fan-out, short-lived result cache        |
| API              | FastAPI + Uvicorn/Gunicorn                                                | ASGI, async I/O, OpenAPI                                              |
| UI               | React + Vite + TailwindCSS                                                | Fast audit workflows and typed API integration                        |
| Model registry   | MLflow                                                                    | Versioning, metrics, promotion gates                                  |
| Observability    | OpenTelemetry Collector + Prometheus + Grafana + Loki + Tempo             | Metrics, logs and traces in one Grafana UI (ADR-0008)                 |

## 4. Service Responsibilities

- **ingestion-producer:** streams synthetic text and images by default, or a
  mounted Jigsaw CSV and image directory; uploads images to MinIO before
  publishing `content.raw` and, when the source has labels,
  `content.ground_truth`. Exposes `/healthz`, `/readyz` and `/status`.
- **api-gateway:** the only public service (ADR-0017). Authenticates API keys
  stored in `api_clients`, applies Redis rate limits, and serves: ingestion of
  text and images (`content.raw`, images to `raw-media/api/`), decision lookup
  and the review queue, content and media for auditors, human reviews (writes
  `audit_reviews` and publishes `content.audit`, ADR-0018), on-demand NLP
  highlighting, semantic search (queries embedded by embedding-worker, Qdrant
  read with the read-only key, ADR-0016), the MLOps summary, and
  `WS /ws/stream`, fed by the Redis channels. The `audit-service` and
  `websocket-gateway` of earlier drafts are modules of this service.
- **nlp-worker:** consumes text events from `content.raw`, scores them with the
  text model in `models.yaml`, stores the result in `model_results` and emits
  `content.nlp.results`. Skips image events. Serves the internal
  `POST /v1/explain` (word-occlusion highlighting, bearer token, one at a time;
  ADR-0019).
- **cv-worker:** consumes image events, reads `media_ref` from the raw-media
  bucket (read-only identity, size and pixel limits), scores it with the image
  model in `models.yaml`, stores and emits `content.cv.results`. Skips text.
- **embedding-worker:** embeds text events with the SentenceTransformers model
  in `models.yaml`, reports the nearest already-sanctioned items as `neighbours`
  on `content.embedding.results`, and upserts the item into Qdrant (the only
  writer). Follows `content.decisions` and `content.audit` to keep each point's
  verdict current, human overturns included, and serves the internal
  `POST /v1/embed` for query embedding (ADR-0016, ADR-0018).
- **decision-engine:** joins NLP/CV/embedding results per content revision
  (state in PostgreSQL), applies `shared/config/policies.yaml` and is the only
  writer of `content.decisions` and the `decisions` table; items with missing
  results become `review_required` at the timeout (ADR-0015). Also stores each
  content revision in `content_events` for auditors and announces new verdicts
  on Redis (best effort, ADR-0017).
- **ui:** React triage, semantic search and MLOps views, served by unprivileged
  nginx that proxies `/v1` and `/ws` to the api-gateway (same origin, strict
  CSP; ADR-0019).

Every Python service builds on the shared library `safestream_common`
(`shared/python/`): environment settings, JSON logging, OpenTelemetry setup,
contract models, the contract-enforcing Kafka producer, the `ContractConsumer`
(retries, DLQ, manual commits), the idempotent `InferenceHandler`, and the
`/healthz`/`/readyz`/`/status` worker shell. Redis pub/sub goes through
`safestream_common.fanout` and internal bearer tokens through
`safestream_common.internal_auth`. Services that touch PostgreSQL use
`safestream_db` (`shared/db/`), Qdrant `safestream_vectors` (`shared/vectors/`);
inference code lives in `safestream_ml` (`ml/`).

Models are configuration, not code (ADR-0013): `shared/config/models.yaml` names
each worker's model (Hugging Face Hub repo pinned to a commit, or a local
fine-tuned directory), its task (multi- or single-label) and label mapping.
Defaults: `unitary/toxic-bert` (the six Jigsaw labels),
`Falconsai/nsfw_image_detection` (`nsfw`) and
`sentence-transformers/all-MiniLM-L6-v2` (384-d embeddings); fine-tuning scripts
produce the DistilBERT and ViT baselines.

## 5. Event Contracts

All events are JSON Schema validated and versioned. The schemas in
`shared/schemas/*.schema.json` (draft 2020-12) are the source of truth; the
Pydantic models in `safestream_common.schemas` mirror them, and CI proves they
agree on every example in `shared/schemas/examples/` (ADR-0011).

| Schema          | Topic(s)                                                                 | Written by                      |
| --------------- | ------------------------------------------------------------------------ | ------------------------------- |
| `content_event` | `content.raw`                                                            | ingestion-producer, api-gateway |
| `model_result`  | `content.nlp.results`, `content.cv.results`, `content.embedding.results` | the matching worker             |
| `decision`      | `content.decisions`                                                      | decision-engine only (AD-004)   |
| `audit_event`   | `content.audit`                                                          | api-gateway (ADR-0018)          |
| `dlq_envelope`  | `content.dlq`                                                            | any consumer, after retries     |
| `ground_truth`  | `content.ground_truth`                                                   | ingestion-producer (ADR-0009)   |

Content event shape (`content_event` 1.0):

```json
{
    "event_id": "uuid",
    "content_id": "uuid",
    "content_type": "text|image",
    "source": "jigsaw|image-dataset|api",
    "occurred_at": "RFC 3339 with offset",
    "idempotency_key": "content_id:version",
    "payload": {
        "text": "required for text, forbidden for image",
        "media_ref": "s3://bucket/key — required for image, forbidden for text",
        "metadata": {}
    },
    "schema_version": "1.0"
}
```

Ground-truth labels never travel in `content.raw`; they go to
`content.ground_truth`, which only MLOps analytics consumes (ADR-0009).

Topics:

- `content.raw`
- `content.nlp.results`
- `content.cv.results`
- `content.embedding.results`
- `content.decisions`
- `content.audit`
- `content.dlq`
- `content.ground_truth`

Kafka message conventions:

- Key: `content_id` (DLQ envelopes for unparseable messages may have no key).
- Headers: `schema`, `schema_version`, `idempotency_key` (when the schema has
  one), and W3C `traceparent` / `tracestate`.
- Value: UTF-8 JSON; optional fields are omitted, never `null`, except
  `dlq_envelope.original.key_b64`.

Reliability rules:

- Partition by `content_id`.
- Producers validate against the schema before sending; invalid events never
  reach Kafka.
- Consumers commit offsets manually after the batch is handled or dead-lettered:
  at-least-once delivery (ADR-0014).
- Consumer idempotency by `idempotency_key`; inference results by
  `(idempotency_key, worker)`, enforced by a unique constraint in
  `model_results`. A redelivered event re-publishes the stored result without
  running the model again.
- Retry with exponential backoff and full jitter.
- Failed events go to `content.dlq` with failure reason and the original bytes:
  immediately when undecodable or permanently invalid (e.g. missing media),
  after the retries otherwise. If the DLQ itself is unavailable the consumer
  stops without committing, so nothing is lost.
- Decision engine waits for the required results with a configurable timeout;
  incomplete events are marked `review_required`. Late results never revise a
  verdict; `decisions` is unique per `idempotency_key`, so redeliveries
  republish the stored verdict (ADR-0015).
- Breaking schema changes bump `schema_version`; consumers accept the previous
  major version for one release (ADR-0011).

## 6. Decision Policy

The policy is configuration: `shared/config/policies.yaml`, read from
`ENGINE_POLICY_PATH` (ADR-0015).

- Required workers per content type: text needs `nlp` and `embedding`, images
  need `cv`; missing results after `result_timeout_ms` (5 s) give
  `review_required` with reason `incomplete_results`.
- Default bands, inclusive at the threshold: `score < 0.35` allow;
  `0.35 ≤ score < 0.75` human review; `score ≥ 0.75` block/quarantine. Severe
  categories have lower thresholds (`threat`, `severe_toxic`: 0.25/0.60;
  `identity_hate`: 0.30/0.70).
- Scores are merged per category across workers (highest wins); the most severe
  band over all categories decides.
- Semantic override: a neighbour at similarity ≥ 0.92 that was already blocked
  in a severe category raises the verdict to `block`; any other sanctioned
  neighbour raises it to `review_required`. It never lowers one.
- Every decision stores model versions, thresholds, all scores, the semantic
  match and the policy version, and can be recomputed from stored rows.
- `policy_versions` keeps each version with the SHA-256 of its content; the
  engine refuses to start if a version is reused with different content.

## 7. Storage Model

**PostgreSQL tables:** `content_events`, `model_results`, `decisions`,
`audit_reviews`, `api_clients`, `model_versions`, `policy_versions`. Each table
is created by a versioned Alembic migration when its first writer lands; today
`model_results` (Phase 2), `policy_versions`, `decisions`, `pending_decisions`
(Phase 3) and `content_events`, `api_clients`, `audit_reviews` (Phase 4,
migration `0003`) exist. `model_versions` arrives with the model registry in
Phase 5.

`model_results`:

| Column                                             | Notes                                                         |
| -------------------------------------------------- | ------------------------------------------------------------- |
| `event_id`                                         | PK, the result event's id                                     |
| `content_id`, `source_event_id`, `idempotency_key` | link to the content event; `(idempotency_key, worker)` unique |
| `worker`, `model_name`, `model_version`            | which model produced it                                       |
| `scores` / `neighbours`                            | JSONB; exactly one is set, by worker type (check constraint)  |
| `latency_ms`, `source_occurred_at`, `produced_at`  | inference and end-to-end latency                              |

`decisions` (one row per `idempotency_key`): `event_id` (the published event),
`content_id`, `decision`, `reason` (`threshold`, `semantic_override`,
`incomplete_results`), `category`, `score`, `scores`, `semantic_match`,
`thresholds`, `policy_version` (foreign key to `policy_versions`),
`model_versions`, `missing_workers`, `decided_at`.

`policy_versions`: `version` (PK), `content_sha256`, `policy` (JSONB),
`registered_at`. `pending_decisions`: revisions waiting for results, with a
deadline; the timeout sweeper claims expired rows with `FOR UPDATE SKIP LOCKED`.

`content_events` (one row per content revision, written by decision-engine):
`idempotency_key` (PK), `event_id`, `content_id`, `content_type`, `source`,
`text` or `media_ref` (exactly one, matching the type), `metadata`,
`occurred_at`, `stored_at`. Retention is a deployment policy (ADR-0018).

`api_clients`: `id`, `name` (unique), `key_sha256` (unique; the key itself is
never stored), `scopes` (`ingest`, `read`, `audit`, `admin`), `role` (`viewer`,
`auditor`, `supervisor`, `admin`; required with `audit`),
`rate_limit_per_minute`, `created_at`, `expires_at`, `revoked_at`.

`audit_reviews` (append-only, ADR-0018): `event_id` (PK, the `audit_event` id),
`decision_event_id` (foreign key to `decisions`), `content_id`, `action`
(`confirm`, `overturn`, `escalate`), `final_decision` (overturns only),
`reviewer_id`, `reviewer_role`, `note`, `previous_review_id` (the review it
follows; unique per decision, so history is linear), `occurred_at`,
`schema_version`, `created_at`. A decision's review state and verdict in force
are derived from its latest review and latest overturn.

Access: the `db-migrate` job owns the schema; services connect as a
least-privilege application role with `SELECT`/`INSERT` only, so stored results,
decisions, reviews and policies are immutable. The exceptions are
`pending_decisions` (work in progress), which it may also update and delete, and
`api_clients.revoked_at`, the only column it may update.

**Qdrant collection:** `moderated_content_embeddings` (cosine, one point per
`content_id`) with payload: `content_id`, `idempotency_key`, `category`,
`decision` (`pending` until decided; replaced by a human overturn),
`decision_event_id`, `reviewed`, `review_action`, `created_at`, `source`,
`content_type`, `policy_version`, `model_version`. Once `reviewed` is set, a
redelivered machine verdict no longer changes the point. The text itself is
never stored there. embedding-worker holds the read-write key; readers use
Qdrant's read-only key. Every query filters on `model_version`.

**MinIO buckets:** `raw-media`, `quarantine`, `exports`.

**Redis:** per-client rate-limit counters (one-minute windows), the pub/sub
channels `<prefix>:decisions` (decision-engine) and `<prefix>:reviews`
(api-gateway) with `{"type", "v": 1, "data"}` messages, and the explanation
cache (one day). Nothing in Redis is a system of record.

## 8. API and Real-Time Interfaces

api-gateway (scope in brackets; `admin` implies every scope):

- `GET /v1/me` — the caller's client name, scopes and role (any key).
- `POST /v1/ingest` [ingest] — asynchronous text ingestion; 202 with the content
  event. `POST /v1/ingest/image` [ingest] — multipart image upload (type checked
  by magic bytes, size capped), stored in `raw-media/api/`.
- `GET /v1/decisions/{content_id}` [read] — the latest decision with its
  content, review state and verdict in force.
- `GET /v1/queue?state=&decision=&limit=&cursor=` [read] — decisions by review
  state and verdict, newest first, keyset-paginated.
- `GET /v1/explanations/{decision_event_id}` [read] — word highlights for a text
  decision (nlp-worker occlusion, cached; ADR-0019).
- `GET /v1/media/{decision_event_id}` [read] — the image of an image decision,
  streamed from `raw-media`.
- `POST /v1/reviews` [audit] — confirm, overturn or escalate a decision with
  `expected_review_id` (409 with the current decision when stale) and an
  optional idempotent `review_id`. `GET /v1/reviews?decision_event_id=` [audit]
  — the review history (ADR-0018).
- `GET /v1/search?q=&limit=&decision=&source=&min_similarity=` [read] — semantic
  search via Qdrant; returns content ids, similarity, verdict, category, source
  and policy version, never the content (ADR-0016).
- `GET /v1/metrics/summary?window_minutes=` [read] — verdicts, reviews and
  overturn rate, queue depth, latency per content type, models, policies.
- `WS /ws/stream` [read] — live `decision` and `review` messages. The key goes
  in the first frame, the `Origin` must be allowed, at most five connections per
  key, slow clients are closed (1013). Use `wss://` in production; the UI
  reaches it through its own origin.
- `GET /healthz` (liveness) and `GET /readyz` (readiness, 503 with per-check
  status) — on every service, including workers. The gateway's `/status` also
  reports Redis, Qdrant and the worker endpoints.

`POST /v1/moderate` (synchronous moderation for B2B clients) is planned for
Phase 5.

Security:

- API keys (`ssk_` + 256 random bits) sent as `X-API-Key`, stored as SHA-256 in
  `api_clients` with scopes, an optional reviewer role, a per-minute limit, an
  expiry and revocation; managed with `make api-key`, `make api-keys` and
  `make api-key-revoke` (ADR-0017).
- Reviewer roles: `viewer` reads; `auditor` reviews unreviewed items;
  `supervisor` and `admin` resolve escalations and revisit closed reviews.
  `review_required` is resolved by an overturn, never confirmed (ADR-0018).
- Redis rate limits per client, shared by all replicas, with `X-RateLimit-*` and
  `Retry-After`; fail-open when Redis is down unless
  `GATEWAY_RATE_LIMIT_FAIL_OPEN=false`.
- Internal endpoints (embedding-worker `POST /v1/embed`, nlp-worker
  `POST /v1/explain`) require a bearer token and are not exposed through the
  gateway.
- The UI keeps the key in `sessionStorage`, talks to one origin and sends a
  strict CSP; images are blurred until revealed (ADR-0019).
- Secrets via environment variables or Docker secrets; never committed.
- Immutable audit records; retention and PII-redaction policy per deployment.

## 9. Observability and MLOps

- OpenTelemetry traces across ingestion → inference → decision → WebSocket;
  context crosses Kafka in message headers.
- Services export OTLP to an OpenTelemetry Collector, which routes traces to
  Tempo, metrics to Prometheus and logs to Loki (ADR-0008).
- Structured JSON logs carry `service`, `trace_id` and `span_id` for
  log-to-trace correlation.
- Prometheus metrics: throughput, latency p50/p95/p99, DLQ count, model score
  distribution, false-positive/negative rates.
- Grafana dashboards: triage volume, confusion matrix, data drift, model
  latency.
- MLflow: model registry, training metrics, promotion gates.
- Drift triggers: PSI/KS tests on score and feature distributions; retraining
  recommendation when thresholds are exceeded.

## 10. Local Docker Compose Baseline

Profiles: `core`, `ml`, `observability`, `dev`. `.env.example` sets
`COMPOSE_PROFILES=core,ml`, so a plain `docker compose up` starts the core stack
and the inference workers.

| Profile         | Services                                                                                                                                                      | Status    |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------- |
| `core`          | `redpanda`, `redpanda-init`, `postgres`, `db-migrate`, `qdrant`, `redis`, `minio`, `minio-init`, `ingestion-producer`, `decision-engine`, `api-gateway`, `ui` | Phase 1–4 |
| `dev`           | everything in `core` plus `redpanda-console`                                                                                                                  | Phase 1   |
| `ml`            | `nlp-worker`, `cv-worker`, `embedding-worker`; needs `core`                                                                                                   | Phase 2–3 |
| `observability` | `otel-collector`, `tempo`, `prometheus`, `loki`, `grafana`, `mlflow`                                                                                          | Phase 5   |

Target services: `redpanda`, `postgres`, `qdrant`, `redis`, `minio`,
`api-gateway` (which hosts the audit and WebSocket modules, ADR-0017),
`ingestion-producer`, `nlp-worker`, `cv-worker`, `embedding-worker`,
`decision-engine`, `ui`, and optional `otel-collector`, `prometheus`, `grafana`,
`loki`, `tempo`, `mlflow`.

All services must define health checks and resource limits. One-shot init jobs
converge infrastructure state and are safe to re-run:

- `redpanda-init` (`infra/scripts/init-topics.sh`): creates every topic in §5
  with partitions, replication and retention from `.env`, raises partition
  counts when configured higher, and disables broker-side topic auto-creation.
- `minio-init` (`infra/scripts/init-buckets.sh`): creates the buckets in §7 and
  least-privilege identities: `ingestion-producer` (list and put on
  `raw-media`), `cv-worker` (list and get on `raw-media`) and `api-gateway` (get
  on `raw-media`, put on `raw-media/api/` only).
- `db-migrate` (`safestream-db migrate`): applies Alembic migrations under an
  advisory lock and maintains the application role and its grants.

Configuration rules:

- Every deployment-specific value (credentials, host ports, bind address,
  advertised hosts) comes from `.env`, with no fallbacks in the compose file. A
  missing variable stops Compose with an explicit error.
- Published ports bind to `HOST_BIND_ADDRESS` (loopback by default).
- Qdrant requires an API key and Redis a password, even locally. Qdrant also has
  a read-only key (`QDRANT_READ_ONLY_API_KEY`) for readers.
- Redpanda exposes an internal listener (`redpanda:9092`) for containers and an
  external one (`REDPANDA_EXTERNAL_ADVERTISED_HOST:REDPANDA_KAFKA_HOST_PORT`)
  for tools and tests on the host.
- MinIO is built from pinned upstream source releases because MinIO no longer
  publishes container images (ADR-0012).
- Datasets are bind-mounted read-only into `ingestion-producer` at `/datasets`
  from `PRODUCER_DATASETS_HOST_DIR`; they are never baked into images or
  committed.

## 11. Architecture Decisions

Full records live in [`docs/adr/`](docs/adr/README.md).

- **ADR-0001:** Standardize on Kafka API instead of keeping RabbitMQ/Kafka
  optional. ([ADR-0001](docs/adr/0001-kafka-api-backbone.md))
- **ADR-0002:** Use Qdrant as the vector database; ChromaDB is dev-only or
  excluded. ([ADR-0002](docs/adr/0002-qdrant-vector-db.md))
- **ADR-0003:** Add MinIO/S3 for media storage.
  ([ADR-0003](docs/adr/0003-object-storage-for-media.md))
- **ADR-0004:** Add a dedicated decision engine; do not let individual workers
  publish final verdicts.
  ([ADR-0004](docs/adr/0004-dedicated-decision-engine.md))
- **ADR-0005:** Use Redis for rate limiting and WebSocket fan-out.
  ([ADR-0005](docs/adr/0005-redis-rate-limit-and-fanout.md))
- **ADR-0006:** Use MLflow and OpenTelemetry from the first next-version
  release. ([ADR-0006](docs/adr/0006-mlflow-and-otel-from-first-release.md))
- **ADR-0007:** Remove the v1 code base rather than migrate it in place.
  ([ADR-0007](docs/adr/0007-remove-v1-legacy-code.md))
- **ADR-0008:** Grafana Tempo is the trace backend.
  ([ADR-0008](docs/adr/0008-trace-backend-grafana-tempo.md))
- **ADR-0009 (proposed):** Ground truth travels on `content.ground_truth`.
  ([ADR-0009](docs/adr/0009-ground-truth-topic.md))
- **ADR-0010 (proposed):** Synthetic images locally; real datasets mounted at
  runtime. ([ADR-0010](docs/adr/0010-synthetic-image-fixtures.md))
- **ADR-0011 (proposed):** JSON Schema is the contract source of truth.
  ([ADR-0011](docs/adr/0011-json-schema-contracts.md))
- **ADR-0012 (proposed):** Build MinIO from upstream source for local use.
  ([ADR-0012](docs/adr/0012-build-minio-from-source.md))
- **ADR-0013 (proposed):** Config-driven Hugging Face models with pinned
  pretrained defaults. ([ADR-0013](docs/adr/0013-model-baseline-and-serving.md))
- **ADR-0014 (proposed):** At-least-once consumers, Postgres-backed idempotency,
  immutable results.
  ([ADR-0014](docs/adr/0014-consumer-semantics-and-result-persistence.md))
- **ADR-0015 (proposed):** The decision engine joins results in PostgreSQL and
  applies a versioned, hash-checked policy:
  ([ADR-0015](docs/adr/0015-decision-join-and-policy.md))
- **ADR-0016 (proposed):** Embeddings in Qdrant with a single writer; semantic
  search through an early api-gateway.
  ([ADR-0016](docs/adr/0016-embeddings-and-semantic-search.md))
- **ADR-0017 (proposed):** The api-gateway is the only public edge: API keys in
  PostgreSQL, Redis rate limits, live stream over Redis pub/sub.
  ([ADR-0017](docs/adr/0017-gateway-edge-auth-and-live-stream.md))
- **ADR-0018 (proposed):** Append-only human reviews with linear history;
  overturns flow back into Qdrant.
  ([ADR-0018](docs/adr/0018-human-review-model.md))
- **ADR-0019 (proposed):** Same-origin React UI, keyboard-first triage,
  occlusion highlighting. ([ADR-0019](docs/adr/0019-triage-ui.md))
