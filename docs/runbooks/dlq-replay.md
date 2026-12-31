# Replaying dead letters

A message lands in `content.dlq` when a consumer cannot process it. It stays
there for 30 days with its original bytes, so it can be sent again once the
cause is fixed. The alert is `MessagesAreDeadLettered`.

## 1. See what failed

```bash
make dlq
```

One line per message: when, which service, from where, the kind of error and
whether it was tried before. No user content is printed.

```bash
make dlq-show EVENT=<event id>     # everything, including the user's content
```

## 2. Fix the cause

| Error type                                                                      | Usual cause                                        | Does a replay help?                        |
| ------------------------------------------------------------------------------- | -------------------------------------------------- | ------------------------------------------ |
| `retries_exhausted`                                                             | Database, Qdrant or MinIO was down for a while     | Yes, once it is back                       |
| `media_not_found`                                                               | The image was not in MinIO, or has expired         | Only if the image is put back              |
| `invalid_image`, `media_too_large`                                              | The file itself                                    | Only after changing the limits or the code |
| `invalid_result`                                                                | The model returned something the contract forbids  | After fixing or rolling back the model     |
| `deserialization`, `schema_validation`, `unexpected_schema`, `unexpected_topic` | A producer sent something that breaks the contract | Only after a code change; must be named    |

## 3. Replay

Nothing is sent without `--yes`:

```bash
make dlq-replay ARGS="--error-type retries_exhausted"                      # shows what would go
make dlq-replay ARGS="--error-type retries_exhausted --yes"                # sends it
make dlq-replay ARGS="--service cv-worker --error-type media_not_found --yes"
make dlq-replay ARGS="--event-id <event id> --yes"
```

Filters combine, and at least one is required. Messages that a replay cannot fix
are left out unless their error type or id is named. A message whose replay
failed is replaced by its newer dead letter, so it is not sent twice.

## 4. Check

- `make dlq` again: a new line marked `is a retry` means it failed once more.
- The content's verdict: `GET /v1/decisions/<content id>`.

## What a replay changes, and what it does not

- **It is safe to repeat.** Every consumer recognises what it already did
  (ADR-0014). Services that had processed the message ignore it.
- **It does not change a verdict.** An item whose model result was missing was
  decided as `review_required` after the policy's timeout. The replay stores the
  missing result, but the item stays in the queue for a person, because verdicts
  are never revised automatically (ADR-0015).
- The entry stays in `content.dlq` until it expires: the topic is a log, not a
  to-do list. A message replayed with success therefore looks like one that was
  never replayed, and a broad filter sends it again. That costs time, nothing
  else.
- Text older than `RETENTION_CONTENT_DAYS` is also gone from the DLQ by then.
  Replaying an entry on its last days stores its content again for a full
  retention period.
