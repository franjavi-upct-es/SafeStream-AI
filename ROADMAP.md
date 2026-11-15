# SafeStream AI Roadmap — Next Version

## Guiding Decisions

- Standardize on **Kafka API compatible Redpanda locally / Kafka in
  production**.
- Use **Qdrant** as the vector database.
- Add **MinIO/S3** for image storage.
- Add **Redis** for rate limiting and WebSocket fan-out.
- Add **decision-engine** as the single policy enforcement point.
- Add **MLflow**, **OpenTelemetry**, **Prometheus/Grafana/Loki/Tempo** before
  release.
- Replace hard-coded `localhost` URLs with environment-driven configuration.
- Start v2 from a clean tree: the v1 code base is removed, not migrated
  (ADR-0007).

## Phase 1 — Weeks 1–2: Foundation and Contracts ✅

**Goals:** reproducible local stack and stable event contracts.

- [x] Remove v1 code (ADR-0007) and record architecture decisions in
      `docs/adr/`.
- [x] Define JSON Schemas for `content.raw`, model results, decisions, audit
      events, DLQ envelopes and ground truth, with valid/invalid examples.
- [x] Build `safestream_common`: settings, JSON logging, tracing, contract
      models, contract-enforcing producer, retry, health router.
- [x] Create Docker Compose profiles (`core`, `dev`; `ml` and `observability`
      reserved for Phases 2 and 5).
- [x] Provision Redpanda, PostgreSQL, Qdrant, Redis, MinIO (built from source,
      ADR-0012).
- [x] Implement topic and bucket initialization, health checks, resource limits
      and `.env.example`.
- [x] Build `ingestion-producer` for text (synthetic or Jigsaw CSV) and images
      (synthetic or mounted directory, ADR-0010), with ground truth on its own
      topic (ADR-0009).
- [x] CI: lint, strict typing, unit tests, schema/model parity, compose config,
      shellcheck, and an integration smoke test against the core stack.

**Exit criteria:** `docker compose up` starts core services; producer injects
valid events; schemas validate in CI.

## Phase 2 — Weeks 3–4: Ingestion and Inference Workers ✅

**Goals:** text and image inference working end-to-end.

- [x] Implement `nlp-worker`: model-agnostic text classifier from `models.yaml`
      (ADR-0013). Default `unitary/toxic-bert` (Jigsaw labels); the DistilBERT
      baseline is trained with `safestream_ml.training.nlp_finetune` once the
      Jigsaw data is available.
- [x] Implement `cv-worker` with a ViT baseline
      (`Falconsai/nsfw_image_detection`) and guarded MinIO media fetch
      (read-only identity, size/pixel limits).
- [x] Add consumer idempotency, retries, and DLQ handling (shared
      `ContractConsumer` and `InferenceHandler`, ADR-0014).
- [x] Persist raw model results in PostgreSQL (first v2 migration, `db-migrate`
      job, least-privilege application role).
- [x] Add unit tests for preprocessing and inference wrappers, plus fine-tuning
      scripts tested on tiny models.
- [x] Measure latency: `make latency` (p50/p95/p99, inference and end-to-end)
      and a CI job summary.

**Exit criteria:** text and image events produce model results; DLQ works; p95
latency is measured locally.

**Carried forward:** fine-tune and evaluate the DistilBERT baseline on the
Jigsaw training split; add an image model covering violence and other non-sexual
categories (Phase 5 model quality).

## Phase 3 — Weeks 5–6: Decision Engine and Semantic Search

**Goals:** final decisions and vector retrieval.

- Implement `decision-engine` to join NLP/CV/embedding results by `content_id`.
- Add configurable policy thresholds in `shared/config/policies.yaml`.
- Implement `embedding-worker` with SentenceTransformers and Qdrant upsert.
- Build semantic search endpoint `GET /v1/search?q=`.
- Store policy version and model versions with every decision.

**Exit criteria:** final decisions are reproducible; semantic search returns
Qdrant results; policy changes are auditable.

## Phase 4 — Weeks 7–8: API, WebSocket, and Audit UI

**Goals:** operator-ready triage and audit workflows.

- Build FastAPI API gateway with API-key auth and Redis rate limiting.
- Implement `WS /ws/stream` and Redis pub/sub fan-out.
- Build React/Vite/Tailwind Triage View with severity colors and NLP
  highlighting.
- Build Semantic Search View and MLOps View skeleton.
- Add keyboard-first audit actions.

**Exit criteria:** UI receives live decisions; auditors can review, resolve, and
search semantically; auth and rate limits are tested.

## Phase 5 — Weeks 9–10: MLOps, Observability, and Security Hardening

**Goals:** production readiness baseline.

- Add OpenTelemetry traces and Prometheus metrics to all services.
- Wire the OpenTelemetry Collector to Tempo, Prometheus and Loki (ADR-0008).
- Build Grafana dashboards: throughput, latency, DLQ, score distribution,
  confusion matrix.
- Add MLflow model registry and promotion gates.
- Implement drift checks and retraining recommendations.
- Add RBAC, audit immutability, retention policy, and PII-redaction hooks.
- Add integration and end-to-end tests.

**Exit criteria:** dashboards are live; traces cross service boundaries; model
versions are traceable; security checklist passes.

## Phase 6 — Weeks 11–12: Load Testing and Release Candidate

**Goals:** validated release candidate.

- Run load tests for ingestion, inference, decision, and WebSocket fan-out.
- Tune Kafka partitions, consumer concurrency, and DB indexes.
- Validate SLOs: text p95 ≤ 800 ms, image p95 ≤ 1500 ms, WebSocket push ≤ 1 s.
- Produce runbooks: startup, DLQ replay, model rollback, incident response.
- Freeze v2.0-next release candidate.

**Exit criteria:** load-test report accepted; DLQ replay tested; rollback
tested; release notes and runbooks published.

## Backlog Priorities

**P0:** event schemas, decision engine, DLQ, MinIO media storage,
environment-driven URLs, auth/rate limiting, observability baseline.  
**P1:** MLflow, drift detection, RBAC, retention/PII policy, load-test
automation.  
**P2:** Kubernetes manifests, multi-region deployment, advanced video
moderation, active-learning loop.
