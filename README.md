# SafeStream AI

Omnichannel, real-time content moderation. User-generated text and images
flow through a Kafka-compatible event backbone into specialised inference
workers; a single decision engine turns their results into auditable
verdicts that human reviewers can inspect, search semantically and correct.

> **Status: v2 rebuild — Phase 1 (foundation and contracts) complete.**
> The local stack, event contracts and ingestion producer are in place;
> inference workers arrive in Phase 2. The v1 implementation was retired
> (ADR-0007) and remains in git history. See [ROADMAP.md](ROADMAP.md).

## Documentation

| Document | What it covers |
| --- | --- |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Services, event contracts, storage, APIs, observability |
| [PROJECT_STRUCTURE.md](PROJECT_STRUCTURE.md) | Repository layout and conventions |
| [ROADMAP.md](ROADMAP.md) | Phased delivery plan and current progress |
| [docs/adr/](docs/adr/README.md) | Architecture decision records |

## What exists today

- **Local stack** — Docker Compose with Redpanda, PostgreSQL, Qdrant, Redis
  and MinIO, plus idempotent init jobs for topics, buckets and least-privilege
  credentials.
- **`ingestion-producer`** — streams synthetic text and images (or a mounted
  Jigsaw CSV and image folder) into `content.raw`. Images go to MinIO first,
  and reference labels go to `content.ground_truth`.
- **Event contracts** — `shared/schemas/`: JSON Schemas (draft 2020-12) for
  every topic, with valid and invalid examples.
- **`safestream-common`** — `shared/python/`: the library every Python
  service builds on (settings, JSON logging, OpenTelemetry, contract models,
  a validating Kafka producer, retries, `/healthz` and `/readyz`).
- **CI** — lint, strict typing, unit tests, schema/model parity, Compose and
  shell checks, and an integration smoke test against the running stack.

## Quick start

Requires Docker Engine 24+ with Compose v2, [uv](https://docs.astral.sh/uv/)
≥ 0.6 and GNU Make.

```bash
cp .env.example .env     # local placeholders; change the passwords for shared use
make up                  # build images and start the core profile (first run compiles MinIO)
make health              # every service healthy, init jobs exited 0
make smoke               # Phase 1 integration test against the running stack
make down                # stop (add `make clean` to delete volumes)
```

With the default `.env`:

| What | Where |
| --- | --- |
| Producer status | `http://127.0.0.1:8101/status` (also `/healthz`, `/readyz`) |
| Kafka (host) | `localhost:19092` |
| MinIO console | `http://127.0.0.1:9001` (root credentials from `.env`) |
| Redpanda Console | `http://127.0.0.1:8088`; start with `COMPOSE_PROFILES=dev make up` |

### Using real datasets

Datasets are mounted, never committed. Put files under `data/` (gitignored),
then set in `.env`:

```bash
PRODUCER_TEXT_SOURCE=jigsaw          # reads data/jigsaw/train.csv
PRODUCER_IMAGE_SOURCE=directory      # reads every image under data/images/
```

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
