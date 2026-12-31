# Security checklist

What protects the stack, how each control is checked, and what is still open.
"Test" names an automated test that fails if the control stops working. Run them
with `make observability && make smoke` and `make ci`.

## Access

| Control                                                                   | Verified by                                                                       |
| ------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| Kafka refuses anonymous and wrong logins                                  | `test_phase5_security.py::test_kafka_refuses_anonymous_and_wrong_logins`          |
| Only decision-engine can publish verdicts (rule 4)                        | `…::test_services_cannot_write_topics_they_do_not_own`                            |
| Nothing that decides can read ground truth (ADR-0009)                     | `…::test_services_cannot_read_what_is_not_theirs`                                 |
| Each service has its own database role with exactly the documented grants | `test_db_results.py::test_role_privileges_are_exactly_the_documented_ones`        |
| No service can alter results, verdicts, content or reviews                | `test_db_results.py::test_services_cannot_step_outside_their_role`                |
| Running services use those roles, not the owner or the old shared one     | `test_phase5_security.py::test_every_service_connects_with_its_own_database_role` |
| MinIO identities are limited to their bucket and action                   | `…::test_storage_identities_are_limited_to_their_job`                             |
| The gateway holds a read-only Qdrant key                                  | `docker-compose.yml`, ADR-0016                                                    |
| API keys are stored as SHA-256; scopes, roles, expiry and revocation hold | `test_gateway_clients.py`, `test_phase4_api.py`                                   |
| Clients are rate limited                                                  | `test_phase4_api.py`                                                              |
| WebSockets check the origin and keep keys out of URLs                     | `test_gateway_stream.py`, `test_phase4_api.py`                                    |
| Internal endpoints need a bearer token                                    | `test_embedding_worker.py`, `test_nlp_worker.py`                                  |

## Data

| Control                                                  | Verified by                                                                         |
| -------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| Personal data is masked before text is stored or shown   | `test_phase5_security.py::test_personal_data_is_masked_before_it_is_stored`         |
| Content is deleted, and reviewers forgotten, on schedule | `test_db_results.py::test_retention_deletes_content_and_forgets_reviewers`          |
| Embeddings of allowed text expire with it (ADR-0023)     | `test_phase6_operations.py::test_old_embeddings_expire_in_qdrant_unless_sanctioned` |
| Images expire with the text                              | `test_phase5_security.py::test_retention_is_configured_and_running`                 |
| Reviews are kept at least six months                     | database check, `test_db_unit.py`                                                   |
| Metrics hold no ids or text                              | `test_phase5_observability.py::test_telemetry_carries_no_content_and_no_ids`        |
| Rejected input is not quoted in logs                     | `test_consumer.py`, `test_telemetry.py`                                             |
| Live messages name a reviewer's role, not the person     | `test_fanout.py`                                                                    |

## Supply chain and configuration

| Control                                                                                | Verified by                                                                   |
| -------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| Models are pinned by commit or SHA-256 and checked at load                             | `test_registry.py::test_tampered_weights_are_refused`                         |
| Every result leads to the exact model that produced it                                 | `test_phase5_mlops.py::test_every_stored_result_points_to_a_registered_model` |
| Dependencies are locked (`uv.lock`, `package-lock.json`); images are pinned by version | CI installs with `--frozen` and `npm ci`                                      |
| No defaults for secrets: a missing variable stops Compose                              | CI, "Compose refuses to start without .env"                                   |
| Services run as a non-root user                                                        | each `Dockerfile`                                                             |
| Ports are published on loopback only                                                   | `HOST_BIND_ADDRESS` in `.env.example`                                         |
| The UI sends a strict CSP                                                              | `test_phase4_api.py`                                                          |

## Open

Known, and acceptable for a personal, single-host stack. Close them before
exposing it to anybody else.

1. **Placeholders.** Every `change-me-*` value in `.env` must be replaced.
2. **No TLS** between containers or in front of the gateway. The settings accept
   `SASL_SSL` for Kafka and `REDIS_TLS`; the edge needs a proxy.
3. **MLflow and Prometheus have no login.** They listen on loopback only.
4. **Rate limiting fails open** when Redis is down (accepted in ADR-0017). Set
   `GATEWAY_RATE_LIMIT_FAIL_OPEN=false` for a public deployment.
5. **Reviewers sign in with API keys,** not single sign-on.
6. **Embeddings of sanctioned text do not expire,** because the near-duplicate
   check needs them (ADR-0023).
7. **`content.raw` and `content.dlq` hold unmasked text** for 7 and 30 days.
8. **Dependencies and images are not scanned** for known vulnerabilities in CI.
