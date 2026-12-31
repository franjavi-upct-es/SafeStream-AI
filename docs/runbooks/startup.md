# Startup, upgrade and sizing

## First start

1. `cp .env.example .env` and replace every `change-me-*` value. Redpanda and
   PostgreSQL store their passwords on the first start; changing one later takes
   more than editing `.env`.
2. `make up`. The first run compiles MinIO and downloads about 900 MB of models.
3. `make health`. Every service must be healthy and the three init jobs
   (`redpanda-init`, `minio-init`, `db-migrate`) must have exited with 0.
4. `make api-key NAME=ui-me SCOPES=read+audit ROLE=supervisor` and sign in to
   the UI with the key it prints.
5. `make smoke` if you want proof that everything works together.

If a service does not start, look at the init jobs first: every service waits
for them. `docker compose logs db-migrate redpanda-init minio-init` shows why
one failed.

| Message                                                      | Cause                                                                            |
| ------------------------------------------------------------ | -------------------------------------------------------------------------------- |
| `required variable X is missing a value`                     | `.env` is older than `docker-compose.yml`. Copy the variable from `.env.example` |
| `range of CPUs is from 0.01 to N`                            | A `*_WORKER_CPUS` value is above what the host has                               |
| `SASL authentication failed`                                 | The Redpanda volume was created with other passwords, or before Phase 5          |
| A worker restarts, saying its model version was reused       | `models.yaml` changed without a new `version` (ADR-0021)                         |
| decision-engine restarts, saying a policy version was reused | `policies.yaml` changed without a new `version` (ADR-0015)                       |

## Stop and restart

- `make down` stops everything and keeps the data. `make up` continues where it
  stopped: consumers resume from their last committed message.
- `docker compose restart <service>` is safe at any time. A service finishes the
  message in hand, commits, and leaves the rest for its next start.
- **`make clean` deletes every volume:** verdicts, reviews, images, embeddings
  and API keys.

## Upgrade

1. Read the notes of the release in `docs/releases/`.
2. Add the new variables of `.env.example` to `.env`.
3. `make up`. `db-migrate` applies the migrations before any service starts, and
   `redpanda-init` adds partitions if `TOPIC_PARTITIONS` grew.
4. `make health && make smoke`.

`make smoke` writes test content into the stack. Skip it where that matters.

## Sizing

The text model decides how much a machine can take. Three settings per worker
control it (`NLP_*`, `CV_*`, `EMBEDDING_*`, ADR-0024):

- `CONCURRENCY`: messages handled at once. Raise it when the consumer lag grows
  while the machine still has idle cores.
- `TORCH_THREADS`: cores per message. Raise it when single long texts are too
  slow although nothing is queueing.
- `WORKER_CPUS`: the container's limit. Keep it at or above
  `CONCURRENCY × TORCH_THREADS`, and leave two cores for the rest of the stack.

`CONCURRENCY` cannot exceed `TOPIC_PARTITIONS`, which can be raised but never
lowered. After raising it on a running stack, restart the services that use
Kafka, because clients look for new partitions only every five minutes and
messages in them would wait that long:

```bash
make up && docker compose restart ingestion-producer api-gateway decision-engine \
  nlp-worker cv-worker embedding-worker mlops-worker
```

An upgrade does not need this: `make up` replaces those containers anyway.

| Machine             | NLP (concurrency / threads / CPUs) | CV          | Embedding   |
| ------------------- | ---------------------------------- | ----------- | ----------- |
| 2–4 cores (default) | 2 / 1 / 2.0                        | 1 / 2 / 2.0 | 2 / 1 / 2.0 |
| 8 cores             | 3 / 1 / 3.0                        | 1 / 2 / 2.0 | 2 / 1 / 2.0 |
| 12 or more cores    | 4 / 1 / 4.0                        | 2 / 2 / 4.0 | 2 / 1 / 2.0 |

With the first row, 2 cores sustain 3 events/s of real comments. The other two
are starting points, not measurements. Threads beyond the CPU limit do not help:
on a 20-thread laptop, 2 / 4 / 2.0 for NLP passed 5 events/s and failed at 10
with the container at its limit. Check yours:

```bash
make load-test                                  # 2, 5 and 10 events/s; 5 must pass
make load-test LOAD_ARGS="--rates 10,20,40"     # look for the limit
```

It takes about eight minutes, pauses the demo producer meanwhile and writes a
report to `data/load/`. Two things to know:

- What it submits stays in the database and shows up in the review queue. Run it
  on a stack whose data you can throw away.
- It uses the comments in `data/jigsaw/train.csv` if that file exists. Without
  it the texts are generated and short, and the result looks better than real
  traffic would.
