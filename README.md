# SafeStream AI

Omnichannel, real-time content moderation. User-generated text and images flow
through a Kafka-compatible event backbone into specialised inference workers; a
single decision engine turns their results into auditable verdicts that human
reviewers can inspect, search semantically and correct.

> **Version 2.0.0** (see [the release notes](docs/releases/2.0.0.md)). Content
> flows from the producer or the API through the NLP, CV and embedding workers
> to one reproducible verdict per item. Reviewers see verdicts arrive live in
> the triage UI, confirm, overturn or escalate them from the keyboard, and
> search moderated text semantically. Every item can be followed across services
> in Grafana, models are watched for drift, and each service holds only the
> permissions it needs. It meets its latency targets at 5 events/s on the target
> machine. The v1 implementation was retired (ADR-0007) and remains in git
> history. See [ROADMAP.md](ROADMAP.md).

## Documentation

| Document                                                 | What it covers                                          |
| -------------------------------------------------------- | ------------------------------------------------------- |
| [ARCHITECTURE.md](ARCHITECTURE.md)                       | Services, event contracts, storage, APIs, observability |
| [PROJECT_STRUCTURE.md](PROJECT_STRUCTURE.md)             | Repository layout and conventions                       |
| [ROADMAP.md](ROADMAP.md)                                 | Phased delivery plan and current progress               |
| [docs/adr/](docs/adr/README.md)                          | Architecture decision records                           |
| [docs/security-checklist.md](docs/security-checklist.md) | Security controls, how each is verified, what is open   |
| [docs/runbooks/](docs/runbooks/README.md)                | Startup and sizing, incidents, DLQ replay, rollback     |
| [docs/releases/](docs/releases/2.0.0.md)                 | Release notes                                           |

## What exists today

- **Local stack** — Docker Compose with Redpanda, PostgreSQL, Qdrant, Redis and
  MinIO, plus idempotent init jobs for topics, buckets and least-privilege
  credentials.
- **`ingestion-producer`** — streams synthetic text and images (or a mounted
  Jigsaw CSV and image folder) into `content.raw`. Images go to MinIO first, and
  reference labels go to `content.ground_truth`.
- **Inference workers** — `nlp-worker` and `cv-worker` score content with the
  models named in `shared/config/models.yaml`, store every result in PostgreSQL
  (`model_results`) and publish it to `content.nlp.results` /
  `content.cv.results`. Redeliveries are not re-scored; bad messages go to
  `content.dlq`.
- **`embedding-worker`** — embeds text with `all-MiniLM-L6-v2`, indexes it in
  Qdrant (no text stored there) and reports near-duplicates of already
  sanctioned content.
- **`decision-engine`** — joins the results per item, applies the versioned
  policy in `shared/config/policies.yaml` and publishes the only verdicts on
  `content.decisions`, each stored with its scores, thresholds, policy and model
  versions so it can be recomputed, and announces it live on Redis.
- **`api-gateway`** — the public API: ingestion, decisions and the review queue,
  append-only human reviews, word highlighting, semantic search, an MLOps
  summary and the `WS /ws/stream` live feed. API keys with scopes and reviewer
  roles live in PostgreSQL; Redis enforces per-client rate limits.
- **`ui`** — React triage, search and MLOps views served by nginx on the same
  origin as the API. Keyboard-first: `?` lists the shortcuts.
- **`mlops-worker`** — stores reference labels, checks every served model for
  drift and quality, recommends retraining with its reasons, and applies the
  retention policy.
- **Observability** — an OpenTelemetry Collector feeding Tempo, Prometheus and
  Loki, with Grafana dashboards and alerts; MLflow as model registry.
- **Model code** — `ml/`: predictors, fine-tuning scripts (DistilBERT, ViT),
  evaluation, drift and the registry client.
- **Event contracts** — `shared/schemas/`: JSON Schemas (draft 2020-12) for
  every topic, with valid and invalid examples.
- **`safestream-common`** — `shared/python/`: the library every Python service
  builds on (settings, JSON logging, OpenTelemetry, contract models, a
  validating Kafka producer, a consumer with retries and DLQ, the worker shell,
  `/healthz` and `/readyz`).
- **`safestream-db`** — `shared/db/`: schema, Alembic migrations and the
  `db-migrate` job. **`safestream-vectors`** — `shared/vectors/`: the Qdrant
  collection.
- **CI** — lint, strict typing, unit tests (Python and UI), schema/model parity,
  Compose and shell checks, and integration tests against the running stack.

## Quick start

Requires Docker Engine 24+ with Compose v2, [uv](https://docs.astral.sh/uv/) ≥
0.6 and GNU Make.

```bash
cp .env.example .env     # local placeholders; change the passwords for shared use
make up                  # build and start core + ml (first run compiles MinIO and
                         # downloads ~900 MB of model weights into a volume)
make health              # every service healthy, init jobs exited 0
make api-key NAME=ui-me SCOPES=read+audit ROLE=supervisor   # prints your key once
make observability       # optional: add Grafana, Prometheus, Loki, Tempo, MLflow
make smoke               # integration tests against the running stack
make latency             # p50/p95/p99 per worker and event-to-decision
make load-test           # load through the API against the SLOs (leaves test data)
make dlq                 # messages that could not be processed
make down                # stop (add `make clean` to delete volumes)
```

With the default `.env`:

| What                               | Where                                                                                                   |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------- |
| Triage UI                          | `http://127.0.0.1:3000` — sign in with the key from `make api-key`                                      |
| API                                | `http://127.0.0.1:8000`, e.g. `curl -H "X-API-Key: $KEY" "http://127.0.0.1:8000/v1/search?q=you+idiot"` |
| Producer status                    | `http://127.0.0.1:8101/status` (also `/healthz`, `/readyz`)                                             |
| NLP / CV / embedding worker status | `http://127.0.0.1:8102/status`, `:8103/status`, `:8104/status`                                          |
| Decision engine status             | `http://127.0.0.1:8105/status` (policy version and hash, counters)                                      |
| MLOps worker status                | `http://127.0.0.1:8106/status` (last model check, last retention run)                                   |
| Grafana                            | `http://127.0.0.1:3001` (login from `.env`); needs `make observability`                                 |
| Prometheus / MLflow                | `http://127.0.0.1:9090`, `http://127.0.0.1:5000`; need `make observability`                             |
| Kafka (host)                       | `localhost:19092`, SASL/SCRAM user `safestream-admin`                                                   |
| MinIO console                      | `http://127.0.0.1:9001` (root credentials from `.env`)                                                  |
| Redpanda Console                   | `http://127.0.0.1:8088`; start with `COMPOSE_PROFILES=dev make up`                                      |

> **Upgrading from 2.0.0-rc.1:** set `SAFESTREAM_IMAGE_TAG=2.0.0` in `.env`,
> then `make up`. **From Phase 5:** add the new variables of `.env.example` to
> `.env` (listed in the [release notes](docs/releases/2.0.0-rc.1.md)), then
> `make up`. **From Phase 4 or earlier:** copy the new `.env.example` over
> `.env` and run `make clean` once. Redpanda reads its login settings only when
> it starts on an empty volume, so the services cannot sign in to an old one.

### API keys and reviewer roles

Keys are stored as SHA-256 hashes in PostgreSQL; the key itself is printed once.
Scopes are `ingest`, `read`, `audit` and `admin` (joined with `+`); `audit`
needs a reviewer role:

| Role                   | Can                                            |
| ---------------------- | ---------------------------------------------- |
| `viewer`               | read the queue, decisions and search           |
| `auditor`              | confirm, overturn or escalate unreviewed items |
| `supervisor` / `admin` | resolve escalations and revisit closed reviews |

```bash
make api-key NAME=ingest-bot SCOPES=ingest   # a client that only ingests
make api-keys                                # list clients (never keys)
make api-key-revoke NAME=ingest-bot          # stops working within 30 s
```

Give each reviewer their own key: the audit trail records the key's client.

### Changing the policy

Edit `shared/config/policies.yaml` **and bump its `version`**, then restart
`decision-engine`. Reusing a version with different content stops the engine at
start-up (the version and its hash are recorded in `policy_versions`).

### Watching the stack

`make observability` starts the whole stack with telemetry on (about 1.5 GB more
memory). In Grafana, _SafeStream: pipeline_ shows throughput, lag, latency
against the targets and failures; _SafeStream: models_ shows scores, drift and
the confusion matrix. To follow one item, open a log line on the pipeline
dashboard and click its trace.

The **Models** view of the UI shows the latest check of each model, what to do
about it and why. A new model first collects `MLOPS_BASELINE_SIZE` results
before anything is compared.

### Data retention

Text, images and the embeddings of allowed text are deleted after
`RETENTION_CONTENT_DAYS` (30). Reviewer names and notes are erased after
`RETENTION_REVIEW_DAYS` (184, six months); the outcome stays. Personal data such
as e-mails and phone numbers is masked before text is stored
(`ENGINE_REDACT_PII`). See ADR-0022 and ADR-0023.

### Using real datasets

Datasets are mounted, never committed. Put files under `data/` (gitignored),
then set in `.env`:

```bash
PRODUCER_TEXT_SOURCE=jigsaw          # reads data/jigsaw/train.csv
PRODUCER_IMAGE_SOURCE=directory      # reads every image under data/images/
```

The default text model was trained on Jigsaw's `train.csv`, so its scores on
that file look better than they are. To judge it, use `test.csv` joined with
`test_labels.csv`; rows labelled `-1` were never scored and are skipped.

### Serving your own models

Fine-tune on your copy of the data, then point `shared/config/models.yaml` at
the output directory (mounted at `/models`):

```bash
uv run python -m safestream_ml.training.nlp_finetune \
    --train-csv data/jigsaw/train.csv --output-dir data/models/nlp-distilbert
# models.yaml -> nlp: { name: nlp-distilbert, uri: file:///models/nlp-distilbert,
#                       version: ft-1, task: multi_label }
```

To version and gate a model before serving it, use the registry (needs
`make observability`):

```bash
make model-register WORKER=nlp DIR=data/models/nlp-distilbert   # -> version 1
make model-promote WORKER=nlp VERSION=1      # checks shared/config/promotion.yaml
```

If every gate passes, the command prints the `models.yaml` entry to paste,
pinned to the exact files. Nothing changes until you edit that file and restart
the worker. A changed entry always needs a new `version`.

For a quick run without downloads, `make models-tiny` writes tiny random models
and `data/models/models.yaml`; set `MODELS_CONFIG_PATH=/models/models.yaml` in
`.env` (this is what CI does). Their scores are meaningless.

## Developing

```bash
make sync            # install the workspace from uv.lock
make ci              # lint + typecheck + schemas-check + unit tests (no Docker)
make ui-install      # UI dependencies (Node 22, see ui/.nvmrc)
make ui-ci           # UI lint + typecheck + tests + build
make ui-dev          # Vite dev server with hot reload, proxying to the running gateway
make help            # all targets
```

Changing a contract:

1. Edit `shared/schemas/<name>.schema.json` and bump its `schema_version`
   (project rule 3).
2. Mirror the change in `safestream_common/schemas.py`.
3. Add or update fixtures under `shared/schemas/examples/<name>/`.
4. Run `make schemas-check`, then update every producer and consumer.

## License

See [LICENSE](LICENSE).
