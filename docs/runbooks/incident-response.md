# Incident response

## First five minutes

1. `make health`: which service is unhealthy, and did the init jobs finish?
2. Grafana, _SafeStream: pipeline_: since when, and does it affect text, images
   or both? Without the `observability` profile, use `make latency` and each
   service's `/status`.
3. Decide whether content is **unmoderated** or only **late**. A missing model
   result never lets content through: after the policy's timeout the item goes
   to `review_required`. So most failures fill the review queue instead of
   letting something pass.
4. Write down the time and what you saw before restarting anything. Logs are
   rotated (three files of 10 MB per service).

## By alert

| Alert                       | Look at                                                                             | Usual action                                                                        |
| --------------------------- | ----------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| `TextDecisionsAreSlow`      | Lag and CPU of nlp-worker and embedding-worker                                      | [Sizing](startup.md#sizing); reduce the traffic if the machine is full              |
| `ImageDecisionsAreSlow`     | The same for cv-worker, and MinIO                                                   | The same                                                                            |
| `ConsumerIsFallingBehind`   | Which consumer group; its `/status`                                                 | Raise its `CONCURRENCY`. If it handles nothing at all, restart it and read its logs |
| `MessagesAreDeadLettered`   | `make dlq`                                                                          | [Replay](dlq-replay.md) after fixing the cause                                      |
| `DecisionsLackModelResults` | Is one worker down, or are all of them slow?                                        | Bring the worker back. The items already decided wait for a reviewer                |
| `ServiceStoppedReporting`   | `docker compose ps`, then its logs                                                  | Restart it. If it stops again, see the table below                                  |
| `ModelNeedsRetraining`      | The Models view: reasons and since when                                             | Not urgent. [Roll back](rollback.md#a-model) if it began with a new version         |
| `RetentionIsNotRunning`     | `job_failures` at `/status` of mlops-worker (text) or embedding-worker (embeddings) | Fix within a day: personal data is being kept longer than promised                  |

## By symptom

| Symptom                                          | Likely cause and action                                                                                                        |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------ |
| Every item goes to `review_required`             | A worker is down or too slow, and verdicts say `incomplete_results`. `docker compose ps`, then `make latency`                  |
| Everything is blocked, or nothing is             | A policy or model change. Compare `policy_version` and the model versions before and after, then [roll back](rollback.md)      |
| The live view stopped, but the queue still fills | Redis. The gateway reconnects by itself, and verdicts are not affected. Reload the UI to catch up                              |
| The API answers 503                              | `/readyz` names the dependency that fails. With `GATEWAY_RATE_LIMIT_FAIL_OPEN=false`, Redis being down also causes it          |
| The API answers 429                              | The client reached its own limit                                                                                               |
| Search finds nothing old                         | Expected: allowed content leaves the index after `RETENTION_CONTENT_DAYS` (ADR-0023)                                           |
| A service restarts again and again               | Its last log line before the restart. Often a reused model or policy version, or a wrong password in `.env`                    |
| The disk is full                                 | `docker system df`. Kafka keeps 7 days and the DLQ 30. Build cache (`docker builder prune`) is safe to delete; volumes are not |

## When a dependency fails

| Down       | What still works                                                                     | When it is back                                |
| ---------- | ------------------------------------------------------------------------------------ | ---------------------------------------------- |
| PostgreSQL | Nothing new is decided. Messages wait, then go to the DLQ                            | Replay `retries_exhausted`                     |
| Redpanda   | Reading and searching. Ingestion and reviews answer 503. Every service turns unready | Consumers continue where they were             |
| Redis      | Everything except the live view. Rate limits are off by default                      | Nothing to do                                  |
| Qdrant     | Images. Texts wait for their embedding, then time out                                | Replay `retries_exhausted` of embedding-worker |
| MinIO      | Texts. Image uploads answer 503                                                      | Replay `retries_exhausted` of cv-worker        |

## A leaked credential

- **An API key:** `make api-key-revoke NAME=<client>`. It stops working within
  30 seconds. Create a new one.
- **A PostgreSQL role or a Kafka user of a service:** change it in `.env` and
  run `make up`. The init jobs set the new password and the services restart
  with it.
- **The Redpanda superuser, the PostgreSQL owner or MinIO root:** these are set
  when the volume is created. Change them in the running service first
  (`rpk security user update`, `ALTER ROLE`), then in `.env`.

## Personal data where it should not be

Text in logs, metrics or traces is a bug in this system, not an accepted risk
(ADR-0020). Stop the export (`OTEL_ENABLED=false`, `make up`), find the source,
and delete the affected Loki, Tempo or Prometheus volume.

## Afterwards

Write down what happened, when it was noticed, what fixed it, and what would
have shown it earlier. If the answer is an alert or a test, add it.
