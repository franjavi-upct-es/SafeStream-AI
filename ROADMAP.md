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

## Phase 3 — Weeks 5–6: Decision Engine and Semantic Search ✅

**Goals:** final decisions and vector retrieval.

- [x] Implement `decision-engine` to join NLP/CV/embedding results per content
      revision, with join state in PostgreSQL, a timeout sweeper and
      `incomplete_results` fail-safe (ADR-0015).
- [x] Add configurable policy thresholds in `shared/config/policies.yaml`
      (per-category bands, required workers, timeout, semantic override).
- [x] Implement `embedding-worker` with SentenceTransformers
      (`all-MiniLM-L6-v2`, pinned) and Qdrant upsert; neighbours of sanctioned
      items feed the semantic override (ADR-0016).
- [x] Build semantic search endpoint `GET /v1/search?q=` in a first
      `api-gateway` (scoped API keys, Qdrant read-only key).
- [x] Store policy version and model versions with every decision;
      `policy_versions` records each version with its content hash.

**Exit criteria:** final decisions are reproducible; semantic search returns
Qdrant results; policy changes are auditable. Checked by
`tests/integration/test_phase3_decisions.py` (recomputes stored decisions,
compares the registered policy hash, searches Qdrant through the gateway).

**Carried forward:** per-service database roles (today every service shares the
application role, so only code review keeps other services from writing
`decisions`) and Kafka topic ACLs for the single-writer rule (Phase 5 security);
image embeddings; using human-reviewed outcomes instead of machine verdicts for
the semantic override (Phase 4 audit); throughput beyond ~2 events/s with real
models on 2 vCPUs (Phase 6 scaling).

## Phase 4 — Weeks 7–8: API, WebSocket, and Audit UI ✅

**Goals:** operator-ready triage and audit workflows.

- [x] Extend the api-gateway into the only public edge (ADR-0017): text and
      image ingestion, decision lookup and review queue, API keys in an
      `api_clients` table (scopes, reviewer roles, expiry, revocation,
      `make api-key`) and Redis rate limiting per client.
- [x] Implement `WS /ws/stream` with Redis pub/sub fan-out (decision-engine
      announces verdicts, the gateway announces reviews; first-frame auth,
      origin check, back-pressure).
- [x] Record human reviews append-only with linear history and conflict
      detection (`audit_reviews`, `content.audit`); content for auditors in
      `content_events`; overturns flow back into Qdrant (ADR-0018).
- [x] Build the React/Vite/Tailwind Triage View with severity colours and NLP
      highlighting (word occlusion served by nlp-worker, ADR-0019).
- [x] Build the Semantic Search View and the MLOps View skeleton
      (`GET /v1/metrics/summary`).
- [x] Add keyboard-first audit actions (`j`/`k`, `c`, `a`/`b`, `e`, `n`, `h`,
      `v`, `?`).

**Exit criteria:** UI receives live decisions; auditors can review, resolve, and
search semantically; auth and rate limits are tested. Checked by
`tests/integration/test_phase4_api.py` (a live decision reaches the UI's
WebSocket within 1 s; escalate → stale conflict → supervisor overturn, stored,
published, pushed live and applied in Qdrant; scopes, roles, expiry, origin and
429 rate limits) and the UI unit tests (`make ui-ci`).

**Carried forward:** `POST /v1/moderate`, synchronous moderation (Phase 5); a
retention and purge job for `content_events` and raw media (Phase 5 security);
per-service database roles and Kafka ACLs (from Phase 3); a review that arrives
before embedding-worker has upserted the item is not applied to Qdrant (rare;
Phase 5); SSO instead of personal API keys for reviewers (Phase 5); throughput
at 5 events/s with real models (Phase 6).

## Phase 5 — Weeks 9–10: MLOps, Observability, and Security Hardening ✅

**Goals:** production readiness baseline.

- [x] Export traces, metrics and logs from every service through one shared
      call, with no content in any of them (ADR-0020).
- [x] Wire the OpenTelemetry Collector to Tempo, Prometheus and Loki (ADR-0008);
      extend traces across Redis to the live push.
- [x] Build Grafana dashboards: throughput, latency, DLQ, score distribution,
      confusion matrix, drift; and Prometheus alerts.
- [x] Add the MLflow registry and promotion gates; record the lineage of every
      served model in `model_versions` (ADR-0021).
- [x] Implement drift checks (PSI and KS), evaluation against ground truth and
      retraining recommendations in the new `mlops-worker`; show them in the
      MLOps view.
- [x] Give each service its own database role and Kafka user with ACLs; expire
      content and reviewer identities; mask personal data (ADR-0022).
- [x] Apply reviews that arrive before the item's embedding (carried over from
      Phase 4).
- [x] Add integration tests for all of it.

**Exit criteria:** dashboards are live; traces cross service boundaries; model
versions are traceable; security checklist passes. Checked by
`tests/integration/test_phase5_observability.py`, `test_phase5_mlops.py` and
`test_phase5_security.py`, and
[docs/security-checklist.md](docs/security-checklist.md).

**Dropped:** `POST /v1/moderate` (no B2B client needs it). **Moved to the
backlog:** single sign-on for reviewers; personal API keys stay.

**Carried forward:** throughput at 5 events/s with real models (Phase 6); an
expiry for embeddings in Qdrant (ADR-0022, open question); alert routing; labels
for images, without which the image model's quality is not measured.

## Phase 6 — Weeks 11–12: Load Testing and Release Candidate ✅

**Goals:** validated release candidate.

- [x] Build a load test that covers ingestion, inference, decision and WebSocket
      fan-out (`make load-test`, ADR-0024).
- [x] Tune partitions, consumer concurrency and database queries from its
      results.
- [x] Validate the SLOs on the target machine at 5 events/s with real models and
      real comments: text p95 ≤ 800 ms, image p95 ≤ 1500 ms, WebSocket push ≤ 1
      s. Measured on 2026-12-31: 452, 273 and 39 ms.
- [x] Expire embeddings of allowed content (ADR-0023, carried over from Phase
      5).
- [x] Write runbooks for startup, DLQ replay, rollback and incident response,
      and run their commands against the stack.
- [x] Prepare release candidate 2.0.0-rc.1 with
      [release notes](docs/releases/2.0.0-rc.1.md).
- [x] Release [2.0.0](docs/releases/2.0.0.md).

**Exit criteria (met):** load-test report accepted; DLQ replay tested; rollback
tested; release notes and runbooks published. Checked by
`tests/integration/test_phase6_operations.py` and `tests/load/`.

**Carried forward:** evaluating the text model on data it was not trained on;
labels for images; alert routing; a faster text model (int8 or ONNX) if traffic
outgrows the target machine.

## Backlog Priorities

**P0:** event schemas, decision engine, DLQ, MinIO media storage,
environment-driven URLs, auth/rate limiting, observability baseline.  
**P1:** MLflow, drift detection, RBAC, retention/PII policy, load-test
automation.  
**P2:** single sign-on for reviewers (OIDC), Kubernetes manifests, multi-region
deployment, advanced video moderation, active-learning loop.
