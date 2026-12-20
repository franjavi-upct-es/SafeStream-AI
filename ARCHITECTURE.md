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
  F -.-> |"content.decisions"| E
  F --> G[(PostgreSQL)]
  F --> I[(Redis Pub/Sub)]
  F --> J[Audit Service]
  I --> K[FastAPI WebSocket Gateway]
  K --> L[React Audit UI]
  G --> M[MLOps Analytics]
  B -.-> |content.ground_truth| M
  H --> N[API Gateway: semantic search]
  N -.-> |query embedding| E
  O[(MinIO / S3)] --> D
  D --> O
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
- **api-gateway:** the public API. Phase 3 serves `GET /v1/search` (API keys
  with scopes; queries embedded by embedding-worker; Qdrant read with the
  read-only key). Ingestion, decision lookup, audit, metrics and Redis rate
  limiting follow in Phase 4 (ADR-0016).
- **nlp-worker:** consumes text events from `content.raw`, scores them with the
  text model in `models.yaml`, stores the result in `model_results` and emits
  `content.nlp.results`. Skips image events.
- **cv-worker:** consumes image events, reads `media_ref` from the raw-media
  bucket (read-only identity, size and pixel limits), scores it with the image
  model in `models.yaml`, stores and emits `content.cv.results`. Skips text.
- **embedding-worker:** embeds text events with the SentenceTransformers model
  in `models.yaml`, reports the nearest already-sanctioned items as `neighbours`
  on `content.embedding.results`, and upserts the item into Qdrant (the only
  writer). Follows `content.decisions` to keep each point's verdict current, and
  serves the internal `POST /v1/embed` for query embedding (ADR-0016).
- **decision-engine:** joins NLP/CV/embedding results per content revision
  (state in PostgreSQL), applies `shared/config/policies.yaml` and is the only
  writer of `content.decisions` and the `decisions` table; items with missing
  results become `review_required` at the timeout (ADR-0015).
- **audit-service:** stores human review actions and exposes audit evidence.
- **websocket-gateway:** subscribes to Redis pub/sub or decision topic and
  pushes live updates.
- **ui:** triage, semantic search, MLOps dashboards.

Every Python service builds on the shared library `safestream_common`
(`shared/python/`): environment settings, JSON logging, OpenTelemetry setup,
contract models, the contract-enforcing Kafka producer, the `ContractConsumer`
(retries, DLQ, manual commits), the idempotent `InferenceHandler`, and the
`/healthz`/`/readyz`/`/status` worker shell. Services that touch PostgreSQL use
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
| `decision`      | `content.decisions`                                                      | decision-engine only (ADR-0004) |
| `audit_event`   | `content.audit`                                                          | audit-service                   |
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
`model_results` (Phase 2) and `policy_versions`, `decisions`,
`pending_decisions` (Phase 3) exist.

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

Access: the `db-migrate` job owns the schema; services connect as a
least-privilege application role with `SELECT`/`INSERT` only, so stored results,
decisions and policies are immutable. The one exception is `pending_decisions`
(work in progress), which it may also update and delete.

**Qdrant collection:** `moderated_content_embeddings` (cosine, one point per
`content_id`) with payload: `content_id`, `idempotency_key`, `category`,
`decision` (`pending` until decided), `created_at`, `source`, `content_type`,
`policy_version`, `model_version`. The text itself is never stored there.
embedding-worker holds the read-write key; readers use Qdrant's read-only key.
Every query filters on `model_version`.

**MinIO buckets:** `raw-media`, `quarantine`, `exports`.

**Redis:** rate-limit counters, WebSocket fan-out, short-lived decision cache.

## 8. API and Real-Time Interfaces

- `POST /v1/moderate` — synchronous moderation for B2B clients.
- `POST /v1/ingest` — asynchronous ingestion.
- `GET /v1/decisions/{content_id}` — decision lookup.
- `GET /v1/search?q=&limit=&decision=&source=&min_similarity=` — semantic search
  via Qdrant (scope `read`); returns content ids, similarity, verdict, category,
  source and policy version, never the content (Phase 3).
- `GET /v1/metrics/summary` — MLOps summary.
- `WS /ws/stream` — live decision stream; use `wss://` in production and
  `VITE_WS_URL` in the UI.
- `GET /healthz` (liveness) and `GET /readyz` (readiness, 503 with per-check
  status) — on every service, including workers.

Security:

- API keys with scopes: `ingest`, `read`, `audit`, `admin`, sent as `X-API-Key`.
  Phase 3 configures them as `client:scopes:sha256(key)` entries in
  `GATEWAY_API_KEYS` (`make api-key`); Phase 4 moves them to `api_clients`.
- Internal endpoints (embedding-worker `POST /v1/embed`) require a bearer token
  and are not exposed through the gateway.
- Auditor RBAC: `viewer`, `auditor`, `supervisor`, `admin`.
- Redis-backed rate limiting.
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

| Profile         | Services                                                                                                                                                | Status    |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- | --------- |
| `core`          | `redpanda`, `redpanda-init`, `postgres`, `db-migrate`, `qdrant`, `redis`, `minio`, `minio-init`, `ingestion-producer`, `decision-engine`, `api-gateway` | Phase 1–3 |
| `dev`           | everything in `core` plus `redpanda-console`                                                                                                            | Phase 1   |
| `ml`            | `nlp-worker`, `cv-worker`, `embedding-worker`; needs `core`                                                                                             | Phase 2–3 |
| `observability` | `otel-collector`, `tempo`, `prometheus`, `loki`, `grafana`, `mlflow`                                                                                    | Phase 5   |

Target services: `redpanda`, `postgres`, `qdrant`, `redis`, `minio`,
`api-gateway`, `ingestion-producer`, `nlp-worker`, `cv-worker`,
`embedding-worker`, `decision-engine`, `audit-service`, `websocket-gateway`,
`ui`, and optional `otel-collector`, `prometheus`, `grafana`, `loki`, `tempo`,
`mlflow`.

All services must define health checks and resource limits. One-shot init jobs
converge infrastructure state and are safe to re-run:

- `redpanda-init` (`infra/scripts/init-topics.sh`): creates every topic in §5
  with partitions, replication and retention from `.env`, raises partition
  counts when configured higher, and disables broker-side topic auto-creation.
- `minio-init` (`infra/scripts/init-buckets.sh`): creates the buckets in §7 and
  least-privilege identities: `ingestion-producer` (list and put on `raw-media`)
  and `cv-worker` (list and get on `raw-media`).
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
