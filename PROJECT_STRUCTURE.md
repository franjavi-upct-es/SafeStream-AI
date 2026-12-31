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
├── docker-compose.yml              ✅  profiles: core, dev, ml, observability
├── .env.example                    ✅  every Compose variable, documented
├── .dockerignore                   ✅
├── Makefile                        ✅  sync, lint, test, up, smoke, api-key, ui-ci, ...
├── pyproject.toml                  ✅  uv workspace root + tool config
├── uv.lock                         ✅
├── .github/workflows/ci.yml        ✅  contracts, python, ui, compose, integration
├── data/                               gitignored; datasets (/datasets) and models (/models)
├── services/
│   ├── api-gateway/                          ✅  the only public service (ADR-0017)
│   │   ├── api_gateway/                      ✅
│   │   │   ├── __main__.py                   ✅  entry point (uvicorn)
│   │   │   ├── app.py                        ✅  probes, /status, every /v1 route, WS /ws/stream
│   │   │   ├── services.py                   ✅  service protocols + production wiring
│   │   │   ├── auth.py                       ✅  Principal, key hashing, cached Authenticator
│   │   │   ├── keys.py                       ✅  api_clients CLI (`make api-key[s|-revoke]`)
│   │   │   ├── ratelimit.py                  ✅  Redis one-minute windows + headers
│   │   │   ├── reviews.py                    ✅  who may confirm / overturn / escalate
│   │   │   ├── stream.py                     ✅  Redis Hub + WebSocket sessions
│   │   │   ├── media.py                      ✅  image sniffing, raw-media put/read
│   │   │   ├── models.py                     ✅  request / response bodies
│   │   │   ├── config.py                     ✅  GATEWAY_* / EMBEDDING_* / EXPLAIN_* settings
│   │   │   ├── embedding_client.py           ✅  embedding-worker POST /v1/embed
│   │   │   ├── explain_client.py             ✅  nlp-worker POST /v1/explain + Redis cache
│   │   │   └── testing.py                    ✅  in-memory services + Harness for unit tests
│   │   ├── pyproject.toml                    ✅
│   │   ├── Dockerfile                        ✅
│   │   └── tests/                            ✅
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
│   │   │   ├── app.py                        ✅  wiring: models.yaml, DB, runtime, POST /v1/explain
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
│   ├── embedding-worker/                     ✅
│   │   ├── embedding_worker/                 ✅
│   │   │   ├── __main__.py                   ✅  entry point (uvicorn)
│   │   │   ├── app.py                        ✅  runtime, decisions + audit follower, POST /v1/embed
│   │   │   ├── config.py                     ✅  WORKER_* settings
│   │   │   └── model.py                      ✅  embed -> neighbours -> Qdrant upsert
│   │   ├── pyproject.toml                    ✅
│   │   ├── Dockerfile                        ✅
│   │   └── tests/                            ✅
│   ├── mlops-worker/                         ✅  monitoring and retention (ADR-0021, ADR-0022)
│   │   ├── mlops_worker/                     ✅
│   │   │   ├── __main__.py                   ✅  entry point (uvicorn)
│   │   │   ├── app.py                        ✅  ground-truth consumer, monitor and retention loops
│   │   │   ├── config.py                     ✅  MLOPS_* settings
│   │   │   └── monitor.py                    ✅  baselines, drift, quality, recommendations
│   │   ├── pyproject.toml                    ✅
│   │   ├── Dockerfile                        ✅  no PyTorch
│   │   └── tests/                            ✅
│   └── decision-engine/                      ✅
│       ├── decision_engine/                  ✅
│       │   ├── __main__.py                   ✅  entry point (uvicorn)
│       │   ├── app.py                        ✅  wiring: policy registration, consumer, sweeper
│       │   ├── config.py                     ✅  ENGINE_* settings
│       │   ├── engine.py                     ✅  join, decide, store content, announce, sweeper
│       │   ├── policy.py                     ✅  policies.yaml model + pure decide()
│       │   └── testing.py                    ✅  in-memory stores for unit tests
│       ├── pyproject.toml                    ✅
│       ├── Dockerfile                        ✅
│       └── tests/                            ✅
├── ml/                                   ✅  safestream-ml package
│   ├── safestream_ml/
│   │   ├── config.py                         ✅  models.yaml schema, label mapping
│   │   ├── loading.py                        ✅  hf://, models:/ and file:// sources
│   │   ├── registry.py                       ✅  MLflow: register, gates, promote, pinned fetch
│   │   ├── testing.py                        ✅  tiny random models (tests, CI)
│   │   ├── inference/
│   │   │   ├── nlp_predictor.py              ✅  TextClassifier, occlusion explain()
│   │   │   ├── cv_predictor.py               ✅  ImageClassifier, safe decoding
│   │   │   ├── labels.py                     ✅  logits -> category scores
│   │   │   └── embedding_predictor.py        ✅  TextEmbedder (SentenceTransformers)
│   │   ├── training/
│   │   │   ├── nlp_finetune.py               ✅  Jigsaw CSV -> multi-label model
│   │   │   ├── cv_finetune.py                ✅  image folders -> single-label model
│   │   │   └── embedding_eval.py
│   │   └── evaluation/
│   │       ├── metrics.py                    ✅  ROC-AUC, P/R/F1
│   │       ├── confusion_matrix.py           ✅  matrices and recommendations
│   │       └── drift.py                      ✅  PSI and Kolmogorov-Smirnov
│   ├── tests/                                ✅
│   ├── pyproject.toml                        ✅  extras: inference (CPU torch), registry (MLflow)
│   └── notebooks/
├── ui/                                   ✅  React 19 + Vite 8 + Tailwind 4 (ADR-0019)
│   ├── src/
│   │   ├── api/                              ✅  types.ts (gateway bodies), client.ts (Api, key store)
│   │   ├── lib/                              ✅  severity, highlight, queue, keys, format
│   │   ├── hooks/                            ✅  useStream (WS + reconnect), useHotkeys
│   │   ├── components/                       ✅  VerdictTag, ScoreBars, HighlightedText, ModelHealth, ...
│   │   ├── views/
│   │   │   ├── TriageView.tsx                ✅  queue + focused item + keyboard actions
│   │   │   ├── SemanticSearchView.tsx        ✅
│   │   │   ├── MLOpsView.tsx                 ✅  metrics, model health, lineage
│   │   │   └── LoginView.tsx                 ✅
│   │   ├── test/                             ✅  Vitest setup + fixtures (FakeSocket)
│   │   ├── App.tsx, main.tsx, index.css      ✅  shell, theme tokens (Tailwind 4 @theme)
│   │   └── **/*.test.ts(x)                   ✅  next to the code they test
│   ├── public/favicon.svg                    ✅
│   ├── nginx/default.conf.template           ✅  static files + /v1, /ws proxy + CSP
│   ├── Dockerfile                            ✅  node build stage -> nginx-unprivileged
│   ├── package.json, package-lock.json       ✅  exact versions
│   ├── .npmrc, .nvmrc                        ✅  legacy-peer-deps; Node 22
│   ├── vite.config.ts                        ✅  dev proxy (VITE_API_PROXY_TARGET) + Vitest
│   ├── eslint.config.js, tsconfig*.json      ✅
│   └── index.html                            ✅
├── infra/
│   ├── docker/
│   │   ├── minio/Dockerfile                  ✅  MinIO + mc from source (ADR-0012)
│   │   └── mlflow/Dockerfile                 ✅  MLflow + PostgreSQL and S3 drivers
│   ├── observability/                    ✅  (ADR-0008, ADR-0020)
│   │   ├── otel-collector/config.yaml        ✅  OTLP in; Tempo, Prometheus, Loki out
│   │   ├── prometheus/                       ✅  prometheus.yml, alerts.yml
│   │   ├── loki/loki.yaml                    ✅
│   │   ├── tempo/tempo.yaml                  ✅
│   │   └── grafana/                          ✅  provisioning/, dashboards/{pipeline,models}.json
│   ├── redpanda/bootstrap.yaml           ✅  SASL and superuser from the first start
│   └── scripts/
│       ├── init-topics.sh                    ✅  topics + auto-create off (redpanda-init)
│       ├── init-acls.sh                      ✅  one Kafka user per service + ACLs (redpanda-init)
│       ├── init-buckets.sh                   ✅  buckets, identities, expiry (minio-init)
│       ├── healthcheck.sh                    ✅  host-side stack health summary
│       ├── check-image-sources.sh            ✅  images contain the checked-out code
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
│   │   │   ├── decisions.py                  ✅  decisions, pending joins, policy registry
│   │   │   ├── content.py                    ✅  content_events repository
│   │   │   ├── clients.py                    ✅  api_clients repository
│   │   │   ├── audit.py                      ✅  audit_reviews + decision read model (queue)
│   │   │   ├── metrics.py                    ✅  MLOps summary queries
│   │   │   ├── mlops.py                      ✅  lineage, ground truth, reports, retention
│   │   │   ├── roles.py                      ✅  one least-privilege role per service
│   │   │   ├── settings.py                   ✅  POSTGRES_* and RETENTION_* settings
│   │   │   ├── cli.py                        ✅  safestream-db migrate|current|check
│   │   │   └── migrations/versions/          ✅  Alembic revisions
│   │   ├── tests/                            ✅
│   │   ├── Dockerfile                        ✅  db-migrate image
│   │   └── pyproject.toml                    ✅
│   ├── vectors/                              ✅  safestream-vectors package
│   │   ├── safestream_vectors/
│   │   │   └── store.py                      ✅  Qdrant collection: upsert, neighbours, search, reviews
│   │   ├── tests/                            ✅
│   │   └── pyproject.toml                    ✅
│   ├── python/                               ✅  safestream-common package
│   │   ├── safestream_common/
│   │   │   ├── config.py                     ✅  service / Kafka / S3 / Qdrant / Redis / topic settings
│   │   │   ├── fanout.py                     ✅  Redis pub/sub broker + live messages ([redis] extra)
│   │   │   ├── internal_auth.py              ✅  bearer-token guard for internal endpoints
│   │   │   ├── logging.py                    ✅  JSON logs + trace ids
│   │   │   ├── tracing.py                    ✅  OTel provider + Kafka propagation
│   │   │   ├── telemetry.py                  ✅  configure_telemetry(): logs, traces, metrics
│   │   │   ├── metrics.py                    ✅  every metric the services emit
│   │   │   ├── http.py                       ✅  request span + latency middleware
│   │   │   ├── redaction.py                  ✅  Redactor hook + PatternRedactor
│   │   │   ├── schemas.py                    ✅  contract models + validation + `check`
│   │   │   ├── kafka.py                      ✅  ContractProducer + topic readiness
│   │   │   ├── consumer.py                   ✅  ContractConsumer: concurrency, retries, DLQ, commits
│   │   │   ├── dlq.py                        ✅  list and replay dead letters (`make dlq`)
│   │   │   ├── inference.py                  ✅  idempotent InferenceHandler
│   │   │   ├── worker_app.py                 ✅  worker HTTP shell, extra consumers, background loops
│   │   │   ├── s3.py                         ✅  S3 client factory ([s3] extra)
│   │   │   ├── retry.py                      ✅  exponential backoff with jitter
│   │   │   ├── testing.py                    ✅  in-memory Kafka/repository fakes
│   │   │   └── health.py                     ✅  /healthz + /readyz router
│   │   ├── tests/                            ✅
│   │   └── pyproject.toml                    ✅
│   └── config/
│       ├── policies.yaml                     ✅  versioned moderation policy (ADR-0015)
│       ├── promotion.yaml                    ✅  gates for a new champion model (ADR-0021)
│       └── models.yaml                       ✅  models served by the workers (ADR-0013)
├── tests/
│   ├── unit/
│   ├── integration/                          ✅
│   │   ├── test_phase1_smoke.py              ✅  Phase 1 exit criteria
│   │   ├── test_phase2_workers.py            ✅  Phase 2 exit criteria
│   │   ├── test_phase3_decisions.py          ✅  Phase 3 exit criteria
│   │   ├── test_phase4_api.py                ✅  Phase 4 exit criteria (UI, auth, limits, reviews)
│   │   ├── test_phase5_observability.py      ✅  dashboards, traces, logs, alerts
│   │   ├── test_phase5_mlops.py              ✅  lineage, model health, MLflow registry
│   │   ├── test_phase5_security.py           ✅  Kafka ACLs, roles, PII, retention
│   │   ├── test_phase6_operations.py         ✅  DLQ replay, model rollback, embedding expiry
│   │   ├── stack.py                          ✅  shared helpers (env, Kafka, Postgres, API keys, HTTP)
│   │   ├── test_db_results.py                ✅  migrations, repository, privileges
│   │   └── make_jigsaw_csv.py                ✅  generated Jigsaw-format CSV
│   └── load/                                 ✅
│       ├── load_test.py                      ✅  load through the API and the live stream (ADR-0024)
│       ├── load_report.py                    ✅  percentiles, SLO verdicts, Markdown
│       ├── test_load_report.py               ✅
│       └── latency_report.py                 ✅  p50/p95/p99 per worker and event-to-decision
└── docs/
    ├── adr/                                  ✅  architecture decision records
    ├── security-checklist.md                 ✅  controls, how each is verified, what is open
    ├── runbooks/                             ✅  startup and sizing, incidents, DLQ replay, rollback
    ├── releases/                             ✅  release notes
    └── api/
```

## Conventions

- One deployable service per directory under `services/`, each a uv workspace
  member with its own `pyproject.toml`.
- Each service's Python package is named after the service in snake_case
  (`services/nlp-worker/nlp_worker/`). All workspace members share one virtual
  environment, so generic names such as `app` would collide.
- A new workspace member is added to the root `pyproject.toml` (`members`,
  `testpaths`, ruff `known-first-party`, mypy `packages` and `mypy_path`) and,
  if it ships an image, to `infra/scripts/check-image-sources.sh`. A service
  Dockerfile copies the `pyproject.toml` of its own package and of its workspace
  dependencies only; `uv sync --frozen --package <name>` needs nothing else.
- Service `tests/` directories are not packages (no `__init__.py`); test module
  names must be unique across the workspace. Reusable fakes live in
  `safestream_common.testing` and `safestream_ml.testing`; service-specific ones
  in a service-prefixed module (e.g. `producer_fakes.py`) or the service's own
  `testing.py` (`decision_engine.testing`, `api_gateway.testing`).
- The moderation policy is configuration (`shared/config/policies.yaml`,
  ADR-0015); changing it requires a new `version`.
- Models are configuration (`shared/config/models.yaml`, ADR-0013). Hub models
  are pinned to a commit, MLflow versions to a SHA-256. Changing an entry needs
  a new `version`; workers refuse to reuse one (ADR-0021). Local models live
  under `data/models/`, must be world-readable (the training scripts ensure it)
  and are mounted at `/models`.
- Schema changes are Alembic revisions in `shared/db/safestream_db/migrations`;
  `safestream-db check` must report no drift. Services never connect as the
  database owner: a new table or service needs a line in `roles.py`, and a new
  topic or consumer one in `infra/scripts/init-acls.sh`.
- Metrics are declared only in `safestream_common/metrics.py`. Labels never hold
  ids, client names or text.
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
- The UI calls relative paths (`/v1`, `/ws`) on its own origin; nginx (or the
  Vite dev server, via `VITE_API_PROXY_TARGET`) proxies them. No host names in
  UI source.
- UI dependencies are pinned exactly; `make ui-ci` runs lint, typecheck, tests
  and build.
- New files start with a comment holding their repository-relative path
  (Markdown and JSON excepted).
- Load tests live in `tests/load` and must cover ingestion, inference, and
  WebSocket fan-out.
