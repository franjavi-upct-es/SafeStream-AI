# Architecture Decision Records

Short records of decisions that shape SafeStream AI. Copy
[`0000-template.md`](0000-template.md) for a new one, take the next free number,
and open it as **Proposed**. A decision becomes **Accepted** when it is merged
with the maintainer's approval. Accepted ADRs are never edited in substance;
write a new ADR that supersedes them.

Per the working protocol, when a decision is ambiguous or you are blocked, stop
and draft an ADR here instead of guessing.

| ADR                                                       | Title                                                                             | Status   |
| --------------------------------------------------------- | --------------------------------------------------------------------------------- | -------- |
| [0001](0001-kafka-api-backbone.md)                        | Standardize on the Kafka API as the event backbone                                | Accepted |
| [0002](0002-qdrant-vector-db.md)                          | Use Qdrant as the vector database                                                 | Accepted |
| [0003](0003-object-storage-for-media.md)                  | Store media in MinIO / S3, never in Kafka or PostgreSQL                           | Accepted |
| [0004](0004-dedicated-decision-engine.md)                 | A dedicated decision engine is the only writer of verdicts                        | Accepted |
| [0005](0005-redis-rate-limit-and-fanout.md)               | Use Redis for rate limiting and WebSocket fan-out                                 | Accepted |
| [0006](0006-mlflow-and-otel-from-first-release.md)        | Use MLflow and OpenTelemetry from the first v2 release                            | Accepted |
| [0007](0007-remove-v1-legacy-code.md)                     | Remove the v1 code base instead of migrating it in place                          | Accepted |
| [0008](0008-trace-backend-grafana-tempo.md)               | Use Grafana Tempo as the trace backend                                            | Accepted |
| [0009](0009-ground-truth-topic.md)                        | Publish dataset ground truth on a dedicated topic                                 | Accepted |
| [0010](0010-synthetic-image-fixtures.md)                  | Generate synthetic images locally; mount real datasets at runtime                 | Accepted |
| [0011](0011-json-schema-contracts.md)                     | JSON Schema is the source of truth for event contracts                            | Accepted |
| [0012](0012-build-minio-from-source.md)                   | Build MinIO from upstream source for local development                            | Accepted |
| [0013](0013-model-baseline-and-serving.md)                | Config-driven Hugging Face models, pinned pretrained defaults                     | Accepted |
| [0014](0014-consumer-semantics-and-result-persistence.md) | At-least-once consumers, Postgres-backed idempotency, immutable results           | Accepted |
| [0015](0015-decision-join-and-policy.md)                  | Decision engine joins in PostgreSQL; versioned, hash-checked policy               | Accepted |
| [0016](0016-embeddings-and-semantic-search.md)            | Embeddings in Qdrant with a single writer; search through an early api-gateway    | Accepted |
| [0017](0017-gateway-edge-auth-and-live-stream.md)         | One public edge: API keys in PostgreSQL, Redis limits, live stream in the gateway | Accepted |
| [0018](0018-human-review-model.md)                        | Append-only human reviews with linear history                                     | Accepted |
| [0019](0019-triage-ui.md)                                 | Same-origin React UI, keyboard-first triage, occlusion highlighting               | Accepted |
| [0020](0020-telemetry-pipeline.md)                        | Telemetry: one OTLP endpoint, three backends, no content                          | Accepted |
| [0021](0021-model-lineage-monitoring-and-registry.md)     | Model lineage, drift monitoring and gated promotion                               | Accepted |
| [0022](0022-least-privilege-and-data-retention.md)        | One identity per service, data retention and PII redaction                        | Accepted |
| [0023](0023-embedding-expiry.md)                          | Embeddings expire with their text, unless they are sanctioned                     | Accepted |
| [0024](0024-capacity-and-load-testing.md)                 | Consumers work on several partitions at once; load tests go through the API       | Accepted |
