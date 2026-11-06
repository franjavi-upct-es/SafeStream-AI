# SafeStream AI

Omnichannel, real-time content moderation. User-generated text and images
flow through a Kafka-compatible event backbone into specialised inference
workers; a single decision engine turns their results into auditable
verdicts that human reviewers can inspect, search semantically and correct.

> **Status: v2 rebuild in progress — Phase 1 (foundation and contracts).**
> The v1 implementation was retired (ADR-0007) and is available in git
> history. There is no runnable end-to-end stack yet; see
> [ROADMAP.md](ROADMAP.md).

## Documentation

| Document                                     | What it covers                                          |
| -------------------------------------------- | ------------------------------------------------------- |
| [ARCHITECTURE.md](ARCHITECTURE.md)           | Services, event contracts, storage, APIs, observability |
| [PROJECT_STRUCTURE.md](PROJECT_STRUCTURE.md) | Target repository layout and conventions                |
| [ROADMAP.md](ROADMAP.md)                     | Phased delivery plan and current progress               |
| [docs/adr/](docs/adr/README.md)              | Architecture decision records                           |

## What exists today

- **Event contracts** — `shared/schemas/`: JSON Schemas (draft 2020-12) for
  every topic, with valid and invalid examples.
- **`safestream-common`** — `shared/python/`: the library every Python
  service builds on (settings, JSON logging, OpenTelemetry, contract models,
  a validating Kafka producer, `/healthz` and `/readyz`).
- **CI** — lint, strict type-checking, unit tests and a schema/model parity
  check on every pull request.

## Developing

Requires [uv](https://docs.astral.sh/uv/) ≥ 0.6 and GNU Make. Python 3.12 is
installed by uv if missing.

```bash
make sync            # install the workspace from uv.lock
make ci              # lint + typecheck + schemas-check + unit tests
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
