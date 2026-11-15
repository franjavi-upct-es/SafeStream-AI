# SafeStream AI Project Structure

This is the **target** layout for v2.0-next. Directories appear as the phase
that needs them lands (see [ROADMAP.md](ROADMAP.md)); nothing is created empty
in advance. Items marked ✅ exist today.

## Repository Layout

```text
safestream-ai/
├── README.md                       ✅
├── ARCHITECTURE.md                 ✅
├── PROJECT_STRUCTURE.md            ✅
├── ROADMAP.md                      ✅
├── docker-compose.yml              ✅  profiles: core, dev (ml, observability later)
├── docker-compose.observability.yml
├── .env.example                    ✅  every Compose variable, documented
├── .dockerignore                   ✅
├── Makefile                        ✅  sync, lint, test, up, smoke, ...
├── pyproject.toml                  ✅  uv workspace root + tool config
├── uv.lock                         ✅
├── .github/workflows/ci.yml        ✅  contracts, python, compose, integration
├── data/                               gitignored; datasets (/datasets) and models (/models)
├── services/
│   ├── api-gateway/
│   │   ├── api_gateway/
│   │   │   ├── main.py
│   │   │   ├── routers/
│   │   │   ├── auth/
│   │   │   ├── rate_limit/
│   │   │   └── schemas/
│   │   ├── pyproject.toml
│   │   ├── Dockerfile
│   │   └── tests/
│   ├── ingestion-producer/                   ✅
│   │   ├── ingestion_producer/               ✅
│   │   │   ├── __main__.py                   ✅  entry point (uvicorn)
│   │   │   ├── app.py                        ✅  FastAPI probes + lifespan
│   │   │   ├── config.py                     ✅  PRODUCER_* settings
│   │   │   ├── pipeline.py                   ✅  ingestion loop, pacing, retries
│   │   │   ├── sources.py                    ✅  synthetic / Jigsaw / image dir
│   │   │   └── media.py                      ✅  S3 upload
│   │   ├── pyproject.toml                    ✅
│   │   ├── Dockerfile                        ✅
│   │   └── tests/                            ✅
│   ├── nlp-worker/                           ✅
│   │   ├── nlp_worker/                       ✅
│   │   │   ├── __main__.py                   ✅  entry point (uvicorn)
│   │   │   ├── app.py                        ✅  wiring: models.yaml, DB, runtime
│   │   │   ├── config.py                     ✅  WORKER_* settings
│   │   │   └── model.py                      ✅  event -> text predictor
│   │   ├── pyproject.toml                    ✅
│   │   ├── Dockerfile                        ✅
│   │   └── tests/                            ✅
│   ├── cv-worker/                            ✅
│   │   ├── cv_worker/                        ✅
│   │   │   ├── __main__.py                   ✅
│   │   │   ├── app.py                        ✅
│   │   │   ├── config.py                     ✅
│   │   │   ├── media.py                      ✅  guarded raw-media reads
│   │   │   └── model.py                      ✅  event -> bytes -> image predictor
│   │   ├── pyproject.toml                    ✅
│   │   ├── Dockerfile                        ✅
│   │   └── tests/                            ✅
│   ├── embedding-worker/
│   │   ├── embedding_worker/
│   │   │   ├── consumer.py
│   │   │   ├── embedder.py
│   │   │   └── qdrant_client.py
│   │   ├── pyproject.toml
│   │   ├── Dockerfile
│   │   └── tests/
│   ├── decision-engine/
│   │   ├── decision_engine/
│   │   │   ├── consumer.py
│   │   │   ├── policy.py
│   │   │   └── aggregator.py
│   │   ├── pyproject.toml
│   │   ├── Dockerfile
│   │   └── tests/
│   ├── audit-service/
│   │   ├── audit_service/
│   │   │   ├── main.py
│   │   │   ├── audit.py
│   │   │   └── models.py
│   │   ├── pyproject.toml
│   │   ├── Dockerfile
│   │   └── tests/
│   └── websocket-gateway/
│       ├── websocket_gateway/
│       │   ├── main.py
│       │   ├── pubsub.py
│       │   └── connection_manager.py
│       ├── pyproject.toml
│       ├── Dockerfile
│       └── tests/
├── ml/                                   ✅  safestream-ml package
│   ├── safestream_ml/
│   │   ├── config.py                         ✅  models.yaml schema, label mapping
│   │   ├── loading.py                        ✅  hf:// and file:// sources
│   │   ├── testing.py                        ✅  tiny random models (tests, CI)
│   │   ├── inference/
│   │   │   ├── nlp_predictor.py              ✅  TextClassifier
│   │   │   ├── cv_predictor.py               ✅  ImageClassifier, safe decoding
│   │   │   ├── labels.py                     ✅  logits -> category scores
│   │   │   └── embedding_predictor.py
│   │   ├── training/
│   │   │   ├── nlp_finetune.py               ✅  Jigsaw CSV -> multi-label model
│   │   │   ├── cv_finetune.py                ✅  image folders -> single-label model
│   │   │   └── embedding_eval.py
│   │   └── evaluation/
│   │       ├── metrics.py                    ✅  ROC-AUC, P/R/F1
│   │       ├── confusion_matrix.py
│   │       └── drift.py
│   ├── tests/                                ✅
│   ├── pyproject.toml                        ✅  CPU-only torch index
│   └── notebooks/
├── ui/
│   ├── src/
│   │   ├── components/
│   │   ├── views/
│   │   │   ├── TriageView.tsx
│   │   │   ├── SemanticSearchView.tsx
│   │   │   └── MLOpsView.tsx
│   │   ├── api/
│   │   ├── hooks/
│   │   ├── lib/
│   │   └── main.tsx
│   ├── public/
│   ├── package.json
│   ├── vite.config.ts
│   └── tailwind.config.ts
├── infra/
│   ├── docker/
│   │   ├── minio/Dockerfile                  ✅  MinIO + mc from source (ADR-0012)
│   │   ├── postgres/
│   │   ├── redpanda/
│   │   ├── qdrant/
│   │   └── redis/
│   ├── observability/
│   │   ├── otel-collector/
│   │   ├── prometheus/
│   │   ├── grafana/
│   │   ├── loki/
│   │   └── tempo/
│   └── scripts/
│       ├── init-topics.sh                    ✅  topics + auto-create off (redpanda-init)
│       ├── init-buckets.sh                   ✅  buckets + producer identity (minio-init)
│       ├── healthcheck.sh                    ✅  host-side stack health summary
│       └── seed-db.sh
├── shared/
│   ├── schemas/                              ✅  contract source of truth (ADR-0011)
│   │   ├── common.schema.json                ✅  shared $defs
│   │   ├── content_event.schema.json         ✅  content.raw
│   │   ├── model_result.schema.json          ✅  content.*.results
│   │   ├── decision.schema.json              ✅  content.decisions
│   │   ├── audit_event.schema.json           ✅  content.audit
│   │   ├── dlq_envelope.schema.json          ✅  content.dlq
│   │   ├── ground_truth.schema.json          ✅  content.ground_truth
│   │   └── examples/<schema>/{valid,invalid}/*.json   ✅
│   ├── db/                                   ✅  safestream-db package
│   │   ├── safestream_db/
│   │   │   ├── tables.py                     ✅  SQLAlchemy Core tables
│   │   │   ├── results.py                    ✅  model_results repository
│   │   │   ├── roles.py                      ✅  least-privilege app role
│   │   │   ├── settings.py                   ✅  POSTGRES_* settings
│   │   │   ├── cli.py                        ✅  safestream-db migrate|current|check
│   │   │   └── migrations/versions/          ✅  Alembic revisions
│   │   ├── tests/                            ✅
│   │   ├── Dockerfile                        ✅  db-migrate image
│   │   └── pyproject.toml                    ✅
│   ├── python/                               ✅  safestream-common package
│   │   ├── safestream_common/
│   │   │   ├── config.py                     ✅  service / Kafka / S3 / topic settings
│   │   │   ├── logging.py                    ✅  JSON logs + trace ids
│   │   │   ├── tracing.py                    ✅  OTel provider + Kafka propagation
│   │   │   ├── schemas.py                    ✅  contract models + validation + `check`
│   │   │   ├── kafka.py                      ✅  ContractProducer + topic readiness
│   │   │   ├── consumer.py                   ✅  ContractConsumer: retries, DLQ, commits
│   │   │   ├── inference.py                  ✅  idempotent InferenceHandler
│   │   │   ├── worker_app.py                 ✅  worker HTTP shell + inference runtime
│   │   │   ├── s3.py                         ✅  S3 client factory ([s3] extra)
│   │   │   ├── retry.py                      ✅  exponential backoff with jitter
│   │   │   ├── testing.py                    ✅  in-memory Kafka/repository fakes
│   │   │   └── health.py                     ✅  /healthz + /readyz router
│   │   ├── tests/                            ✅
│   │   └── pyproject.toml                    ✅
│   └── config/
│       ├── policies.yaml
│       └── models.yaml                       ✅  models served by the workers (ADR-0013)
├── tests/
│   ├── unit/
│   ├── integration/                          ✅
│   │   ├── test_phase1_smoke.py              ✅  Phase 1 exit criteria
│   │   ├── test_phase2_workers.py            ✅  Phase 2 exit criteria
│   │   ├── test_db_results.py                ✅  migrations, repository, privileges
│   │   └── make_jigsaw_csv.py                ✅  generated Jigsaw-format CSV
│   ├── e2e/
│   └── load/                                 ✅
│       └── latency_report.py                 ✅  p50/p95/p99 from model_results
└── docs/
    ├── adr/                                  ✅  architecture decision records
    ├── runbooks/
    └── api/
```

## Conventions

- One deployable service per directory under `services/`, each a uv workspace
  member with its own `pyproject.toml`.
- Each service's Python package is named after the service in snake_case
  (`services/nlp-worker/nlp_worker/`). All workspace members share one virtual
  environment, so generic names such as `app` would collide.
- A new workspace member is added to the root `pyproject.toml` (`members`,
  `testpaths`, mypy `packages`). A service Dockerfile copies the
  `pyproject.toml` of its own package and of its workspace dependencies only;
  `uv sync --frozen --package <name>` needs nothing else.
- Service `tests/` directories are not packages (no `__init__.py`); test module
  names must be unique across the workspace. Reusable fakes live in
  `safestream_common.testing` and `safestream_ml.testing`; service-specific ones
  in a service-prefixed module (e.g. `producer_fakes.py`).
- Models are configuration (`shared/config/models.yaml`, ADR-0013). Hub models
  are pinned to a commit; local models live under `data/models/`, must be
  world-readable (the training scripts ensure it) and are mounted at `/models`.
- Schema changes are Alembic revisions in `shared/db/safestream_db/migrations`;
  `safestream-db check` must report no drift. Services never connect as the
  database owner.
- Shared contracts live in `shared/schemas` and are versioned; every change
  bumps `schema_version` and updates all producers and consumers (rule 3).
- Every schema has `valid/` and `invalid/` examples; `make schemas-check` fails
  if a fixture is mislabelled or the Pydantic mirror disagrees.
- Python services depend on `safestream-common` and never re-implement config,
  logging, tracing, retry or health plumbing.
- Unit tests live next to the code they test (`services/*/tests`,
  `shared/python/tests`); cross-service tests live in the root `tests/` and
  carry the `integration` marker when they need the Compose stack.
- Model artifacts and datasets are never committed; use MLflow or object
  storage, and mount local datasets from the gitignored `data/` directory.
- Every service has a Dockerfile, `/healthz` and `/readyz`, structured logs,
  traces, and tests. Images run as a non-root user.
- Compose has no fallbacks for deployment values; `.env.example` documents every
  variable.
- UI reads `VITE_API_URL` and `VITE_WS_URL`; no hard-coded localhost in source.
- New files start with a comment holding their repository-relative path
  (Markdown and JSON excepted).
- Load tests live in `tests/load` and must cover ingestion, inference, and
  WebSocket fan-out.
