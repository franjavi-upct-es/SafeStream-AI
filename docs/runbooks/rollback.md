# Rolling back

Three things can be rolled back on their own: a model, a policy, or the whole
release. In all three, what was already decided stays as it is. A verdict
records the model and policy versions behind it, so the affected ones can be
found.

## A model

When: the Models view recommends `retrain`, reviewers overturn many verdicts
after a change, or a worker does not start with the new model.

1. Find the previous version. The Models view lists every version served, and so
   does the database:

    ```bash
    docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
      -c "SELECT worker, name, version, first_served_at FROM model_versions ORDER BY first_served_at DESC"'
    ```

2. Put its entry back in `shared/config/models.yaml`, exactly as it was:
   `git log -p shared/config/models.yaml` has it. The same version with a
   changed entry is refused.
3. `docker compose restart nlp-worker` (or `cv-worker`).
4. `make health`, then check the version at the worker's `/status`.

Messages that arrive during the restart wait in Kafka. Those that wait longer
than the policy's `result_timeout_ms` are decided as `review_required`.

**Embeddings are different.** Vectors from two models cannot be compared, so
after changing the embedding model, search and the near-duplicate check only see
items embedded with the model in use. Rolling back makes the earlier ones
visible again, and a model with another vector size needs its own
`QDRANT_COLLECTION`.

If the model came from MLflow, move its alias back too, so that the next
candidate is compared with the right one:
`make model-promote WORKER=nlp VERSION=<n>`. This does not deploy anything.

## A policy

1. Put the previous content **and its previous `version`** back in
   `shared/config/policies.yaml` (`git log -p shared/config/policies.yaml`).
2. `docker compose restart decision-engine`.
3. `make smoke` is not needed; the engine's `/status` shows the version and
   hash.

decision-engine accepts an old version again because its hash matches the one on
record. To find what the withdrawn policy decided:

```sql
SELECT content_id, decision, category FROM decisions
WHERE policy_version = '<withdrawn version>' AND decision <> 'allow';
```

## A release

Only the images go back. The checkout, `.env` and the database stay.

1. Set `SAFESTREAM_IMAGE_TAG` in `.env` to the previous tag. Its images must
   still exist: `docker images 'safestream/*'`.
2. Start the services without the init jobs:

    ```bash
    docker compose up --detach --no-build --no-deps --wait \
      ingestion-producer decision-engine api-gateway ui \
      nlp-worker cv-worker embedding-worker mlops-worker
    ```

3. `make health`.

Do not use `make up` here. It would rebuild the new code under the old tag, and
the previous `db-migrate` would stop with `Can't locate revision`, because the
database is ahead of it. The database itself is not rolled back: migrations only
add things, which the previous release ignores. A release that breaks this must
say so in its notes.

To return to the new release, restore the tag and run `make up`.
