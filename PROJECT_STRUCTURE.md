# SafeStream AI Project Structure

This is the **target** layout for v2.0-next. Directories appear as the phase
that needs them lands (see [ROADMAP.md](ROADMAP.md)); nothing is created
empty in advance. Items marked ✅ exist today.

## Repository Layout

```text
safestream-ai/
├── README.md                       ✅
├── ARCHITECTURE.md                 ✅
├── PROJECT_STRUCTURE.md            ✅
├── ROADMAP.md                      ✅
├── docker-compose.yml
├── docker-compose.observability.yml
├── .env.example
├── Makefile                        ✅
├── pyproject.toml                  ✅  uv workspace root + tool config
├── uv.lock                         ✅
├── .github/workflows/ci.yml        ✅
├── services/
│   ├── api-gateway/
│   │   ├── app/
│   │   │   ├── main.py
│   │   │   ├── routers/
│   │   │   ├── auth/
│   │   │   ├── rate_limit/
│   │   │   └── schemas/
│   │   ├── Dockerfile
│   │   └── tests/
│   ├── ingestion-producer/
│   │   ├── producer.py
│   │   ├── datasets/
│   │   ├── config.py
│   │   ├── Dockerfile
│   │   └── tests/
│   ├── nlp-worker/
│   │   ├── app/
│   │   │   ├── consumer.py
│   │   │   ├── model.py
│   │   │   └── tokenizer.py
│   │   ├── Dockerfile
│   │   └── tests/
│   ├── cv-worker/
│   │   ├── app/
│   │   │   ├── consumer.py
│   │   │   ├── model.py
│   │   │   └── preprocess.py
│   │   ├── Dockerfile
│   │   └── tests/
│   ├── embedding-worker/
│   │   ├── app/
│   │   │   ├── consumer.py
│   │   │   ├── embedder.py
│   │   │   └── qdrant_client.py
│   │   ├── Dockerfile
│   │   └── tests/
│   ├── decision-engine/
│   │   ├── app/
│   │   │   ├── consumer.py
│   │   │   ├── policy.py
│   │   │   └── aggregator.py
│   │   ├── Dockerfile
│   │   └── tests/
│   ├── audit-service/
│   │   ├── app/
│   │   │   ├── main.py
│   │   │   ├── audit.py
│   │   │   └── models.py
│   │   ├── Dockerfile
│   │   └── tests/
│   └── websocket-gateway/
│       ├── app/
│       │   ├── main.py
│       │   ├── pubsub.py
│       │   └── connection_manager.py
│       ├── Dockerfile
│       └── tests/
├── ml/
│   ├── training/
│   │   ├── nlp_finetune.py
│   │   ├── cv_finetune.py
│   │   └── embedding_eval.py
│   ├── evaluation/
│   │   ├── metrics.py
│   │   ├── confusion_matrix.py
│   │   └── drift.py
│   ├── inference/
│   │   ├── nlp_predictor.py
│   │   ├── cv_predictor.py
│   │   └── embedding_predictor.py
│   ├── models/
│   │   └── README.md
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
│   │   ├── postgres/
│   │   ├── redpanda/
│   │   ├── qdrant/
│   │   ├── redis/
│   │   └── minio/
│   ├── observability/
│   │   ├── otel-collector/
│   │   ├── prometheus/
│   │   ├── grafana/
│   │   ├── loki/
│   │   └── tempo/
│   └── scripts/
│       ├── init-topics.sh
│       ├── seed-db.sh
│       └── healthcheck.sh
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
│   ├── python/                               ✅  safestream-common package
│   │   ├── safestream_common/
│   │   │   ├── config.py                     ✅  service / Kafka / topic settings
│   │   │   ├── logging.py                    ✅  JSON logs + trace ids
│   │   │   ├── tracing.py                    ✅  OTel provider + Kafka propagation
│   │   │   ├── schemas.py                    ✅  contract models + validation + `check`
│   │   │   ├── kafka.py                      ✅  ContractProducer
│   │   │   └── health.py                     ✅  /healthz + /readyz router
│   │   ├── tests/                            ✅
│   │   └── pyproject.toml                    ✅
│   └── config/
│       ├── policies.yaml
│       └── models.yaml
├── tests/
│   ├── unit/
│   ├── integration/
│   ├── e2e/
│   └── load/
└── docs/
    ├── adr/                                  ✅  architecture decision records
    ├── runbooks/
    └── api/
```

## Conventions

- One deployable service per directory under `services/`.
- Shared contracts live in `shared/schemas` and are versioned; every change
  bumps `schema_version` and updates all producers and consumers (rule 3).
- Every schema has `valid/` and `invalid/` examples; `make schemas-check`
  fails if a fixture is mislabelled or the Pydantic mirror disagrees.
- Python services depend on `safestream-common` as a uv workspace member and
  never re-implement config, logging, tracing or health plumbing.
- Unit tests live next to the code they test (`services/*/tests`,
  `shared/python/tests`); cross-service tests live in the root `tests/`.
- Model artifacts are never committed; use MLflow or object storage.
- Every service has a Dockerfile, health endpoint, structured logs, and tests.
- UI reads `VITE_API_URL` and `VITE_WS_URL`; no hard-coded localhost in source.
- Environment configuration is documented in `.env.example`.
- New files start with a comment holding their repository-relative path
  (Markdown and JSON excepted).
- Load tests live in `tests/load` and must cover ingestion, inference, and
  WebSocket fan-out.
