# ADR-0011: JSON Schema is the source of truth for event contracts

- **Status:** Accepted
- **Date:** 2026-10-29
- **Related:** ARCHITECTURE.md §5; project rule 3; `shared/schemas/`

## Context

Contracts must be language-neutral (the UI is TypeScript), validated in CI and
versioned. Python services also want typed models for ergonomics.

## Decision

- Each event type has one JSON Schema (draft 2020-12) in `shared/schemas/`, with
  `schema_version` fixed by a `const`. Versions are per schema.
- `safestream_common.schemas` holds hand-written Pydantic models mirroring each
  schema. A parity test validates every example fixture with both and fails if
  they disagree, and checks that model output validates against the schema.
- Producers validate against the JSON Schema before publishing
  (`ContractProducer`); invalid events never reach Kafka.
- Kafka message metadata travels in headers: `traceparent`, `schema`,
  `schema_version`, `idempotency_key`. The message key is `content_id`.
- Breaking changes bump the major version and are published on the same topic;
  consumers must accept the previous major version for one release.

## Consequences

- Two representations to keep in sync, guarded by the parity test.
- Cross-field rules that JSON Schema cannot express are avoided, so both
  validators agree.

## Alternatives considered

- **Generate Pydantic from JSON Schema** (`datamodel-code-generator`) — adds a
  build step and dependency; revisit if the schema count grows.
- **Pydantic as source, export JSON Schema** — exported schemas are verbose and
  tie the contract to one library's serialization choices.
- **Avro / Protobuf with a schema registry** — stronger evolution tooling, but
  adds a registry service; revisit for production Kafka.
