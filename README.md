# SafeStream AI

Omnichannel, real-time content moderation. User-generated text and images flow
through a Kafka-compatible event backbone into specialised inference workers; a
single decision engine turns their results into auditable verdicts that human
reviewers can inspect, search semantically and correct.

> **Status: v2 rebuild — Phase 3 (decision engine and semantic search)
> complete.** Content flows from the producer through the NLP, CV and embedding
> workers to one reproducible verdict per item on `content.decisions`, and
> moderated text is searchable semantically through the API gateway. The audit
> UI and live stream arrive in Phase 4. The v1 implementation was retired
> (ADR-0007) and remains in git history. See [ROADMAP.md](ROADMAP.md).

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
  versions so it can be recomputed.
- **`api-gateway`** — `GET /v1/search?q=` semantic search, behind API keys.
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
- **CI** — lint, strict typing, unit tests, schema/model parity, Compose and
  shell checks, and an integration smoke test against the running stack.

## Quick start

Requires Docker Engine 24+ with Compose v2, [uv](https://docs.astral.sh/uv/) ≥
0.6 and GNU Make.

```bash
cp .env.example .env     # local placeholders; change the passwords for shared use
make up                  # build and start core + ml (first run compiles MinIO and
                         # downloads ~900 MB of model weights into a volume)
make health              # every service healthy, init jobs exited 0
make smoke               # integration tests against the running stack
make latency             # p50/p95/p99 per worker and event-to-decision
make down                # stop (add `make clean` to delete volumes)
```

With the default `.env`:

| What                               | Where                                                                                       |
| ---------------------------------- | ------------------------------------------------------------------------------------------- |
| Producer status                    | `http://127.0.0.1:8101/status` (also `/healthz`, `/readyz`)                                 |
| NLP / CV / embedding worker status | `http://127.0.0.1:8102/status`, `:8103/status`, `:8104/status`                              |
| Decision engine status             | `http://127.0.0.1:8105/status` (policy version and hash, counters)                          |
| Semantic search                    | `curl -H "X-API-Key: $GATEWAY_SMOKE_API_KEY" "http://127.0.0.1:8000/v1/search?q=you+idiot"` |
| Kafka (host)                       | `localhost:19092`                                                                           |
| MinIO console                      | `http://127.0.0.1:9001` (root credentials from `.env`)                                      |
| Redpanda Console                   | `http://127.0.0.1:8088`; start with `COMPOSE_PROFILES=dev make up`                          |

The local key in `.env.example` is a placeholder. Create real ones with
`make api-key NAME=<client> SCOPES=read` and put the printed entry in
`GATEWAY_API_KEYS`.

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
