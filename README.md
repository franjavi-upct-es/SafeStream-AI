# SafeStream AI

Omnichannel, real-time content moderation. User-generated text and images flow
through a Kafka-compatible event backbone into specialised inference workers; a
single decision engine turns their results into auditable verdicts that human
reviewers can inspect, search semantically and correct.

> **Status: v2 rebuild — Phase 4 (API, live stream and audit UI) complete.**
> Content flows from the producer or the API through the NLP, CV and embedding
> workers to one reproducible verdict per item. Reviewers see verdicts arrive
> live in the triage UI, confirm, overturn or escalate them from the keyboard,
> and search moderated text semantically. Observability, MLflow and security
> hardening arrive in Phase 5. The v1 implementation was retired (ADR-0007) and
> remains in git history. See [ROADMAP.md](ROADMAP.md).

## Documentation

| Document                                     | What it covers                                          |
| -------------------------------------------- | ------------------------------------------------------- |
| [ARCHITECTURE.md](ARCHITECTURE.md)           | Services, event contracts, storage, APIs, observability |
| [PROJECT_STRUCTURE.md](PROJECT_STRUCTURE.md) | Repository layout and conventions                       |
| [ROADMAP.md](ROADMAP.md)                     | Phased delivery plan and current progress               |
| [docs/adr/](docs/adr/README.md)              | Architecture decision records                           |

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
- **Model code** — `ml/`: predictors, fine-tuning scripts (DistilBERT, ViT) and
  metrics.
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
make smoke               # integration tests against the running stack
make latency             # p50/p95/p99 per worker and event-to-decision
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
| Kafka (host)                       | `localhost:19092`                                                                                       |
| MinIO console                      | `http://127.0.0.1:9001` (root credentials from `.env`)                                                  |
| Redpanda Console                   | `http://127.0.0.1:8088`; start with `COMPOSE_PROFILES=dev make up`                                      |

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

### Using real datasets

Datasets are mounted, never committed. Put files under `data/` (gitignored),
then set in `.env`:

```bash
PRODUCER_TEXT_SOURCE=jigsaw          # reads data/jigsaw/train.csv
PRODUCER_IMAGE_SOURCE=directory      # reads every image under data/images/
```

### Serving your own models

Fine-tune on your copy of the data, then point `shared/config/models.yaml` at
the output directory (mounted at `/models`):

```bash
uv run python -m safestream_ml.training.nlp_finetune \
    --train-csv data/jigsaw/train.csv --output-dir data/models/nlp-distilbert
# models.yaml -> nlp: { name: nlp-distilbert, uri: file:///models/nlp-distilbert,
#                       version: ft-1, task: multi_label }
```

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
