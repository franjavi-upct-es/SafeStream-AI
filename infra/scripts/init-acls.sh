#!/usr/bin/env bash
# infra/scripts/init-acls.sh
# One Kafka user per service, each allowed only the topics it needs
# (ADR-0022). Runs after init-topics.sh in the one-shot `redpanda-init`
# Compose service and is safe to re-run: passwords are re-applied and
# existing ACLs are left as they are.
#
# This is where "only decision-engine writes content.decisions" (rule 4)
# stops being a convention: the broker refuses everybody else.
#
# Removing a grant below does not revoke it from a running cluster; use
# `rpk security acl delete` for that.
#
# Configuration (environment):
#   KAFKA_BROKERS, REDPANDA_ADMIN_HOSTS      as in init-topics.sh
#   RPK_USER, RPK_PASS, RPK_SASL_MECHANISM   the superuser (read by rpk)
#   KAFKA_PASSWORD_<SERVICE>                 required, one per service
#   TOPIC_<NAME>                             optional topic-name overrides

set -euo pipefail

: "${KAFKA_BROKERS:?KAFKA_BROKERS is required}"
: "${REDPANDA_ADMIN_HOSTS:?REDPANDA_ADMIN_HOSTS is required}"
: "${RPK_USER:?RPK_USER is required}"
: "${RPK_PASS:?RPK_PASS is required}"
: "${RPK_SASL_MECHANISM:?RPK_SASL_MECHANISM is required}"

RPK=(rpk -X "brokers=${KAFKA_BROKERS}" -X "admin.hosts=${REDPANDA_ADMIN_HOSTS}")

RAW="${TOPIC_RAW:-content.raw}"
NLP="${TOPIC_NLP_RESULTS:-content.nlp.results}"
CV="${TOPIC_CV_RESULTS:-content.cv.results}"
EMBEDDING="${TOPIC_EMBEDDING_RESULTS:-content.embedding.results}"
DECISIONS="${TOPIC_DECISIONS:-content.decisions}"
AUDIT="${TOPIC_AUDIT:-content.audit}"
TRUTH="${TOPIC_GROUND_TRUTH:-content.ground_truth}"
DLQ="${TOPIC_DLQ:-content.dlq}"

# service | reads | writes. A service that reads also gets its own consumer
# groups: the ones whose name starts with the service's name.
GRANTS=(
  "ingestion-producer||${RAW},${TRUTH}"
  "nlp-worker|${RAW}|${NLP},${DLQ}"
  "cv-worker|${RAW}|${CV},${DLQ}"
  "embedding-worker|${RAW},${DECISIONS},${AUDIT}|${EMBEDDING},${DLQ}"
  "decision-engine|${RAW},${NLP},${CV},${EMBEDDING}|${DECISIONS},${DLQ}"
  "api-gateway||${RAW},${AUDIT}"
  "mlops-worker|${TRUTH}|${DLQ}"
)

log() {
  printf '{"service":"redpanda-init","level":"%s","event":"%s"%s}\n' \
    "$1" "$2" "${3:+,$3}"
}

allow() { # <service> <rpk acl flags...>
  local principal="User:$1"
  shift
  "${RPK[@]}" security acl create --allow-principal "${principal}" "$@" >/dev/null
}

for entry in "${GRANTS[@]}"; do
  IFS='|' read -r service reads writes <<< "${entry}"
  variable="KAFKA_PASSWORD_$(tr '[:lower:]-' '[:upper:]_' <<< "${service}")"
  password="${!variable:?${variable} is required}"

  "${RPK[@]}" security user create "${service}" \
    -p "${password}" --mechanism "${RPK_SASL_MECHANISM}" >/dev/null 2>&1 || true
  # `create` fails for, or keeps the old password of, an existing user.
  "${RPK[@]}" security user update "${service}" \
    --new-password "${password}" --mechanism "${RPK_SASL_MECHANISM}" >/dev/null

  if [[ -n "${reads}" ]]; then
    allow "${service}" --operation read,describe --topic "${reads}"
    allow "${service}" --operation read,describe \
      --group "${service}" --resource-pattern-type prefixed
  fi
  if [[ -n "${writes}" ]]; then
    allow "${service}" --operation write,describe --topic "${writes}"
    # Every producer is idempotent (enable.idempotence).
    allow "${service}" --operation idempotent_write --cluster
  fi
  log info kafka_user_ready "\"user\":\"${service}\",\"reads\":\"${reads}\",\"writes\":\"${writes}\""
done

log info kafka_access_ready "\"users\":${#GRANTS[@]}"
