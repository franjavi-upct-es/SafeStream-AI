#!/usr/bin/env bash
# infra/scripts/init-topics.sh
# Idempotently creates and converges every SafeStream Kafka topic.
#
# Runs inside the Redpanda image (needs `rpk`) as the one-shot `redpanda-init`
# Compose service, and can be re-run at any time:
#   * missing topics are created with the configured partitions/replication;
#   * existing topics get their retention converged and their partition count
#     raised if the configuration asks for more (it can never be lowered);
#   * broker-side topic auto-creation is switched off, so a typo in a topic
#     name fails loudly instead of silently creating a new topic.
#
# Configuration (environment):
#   KAFKA_BROKERS               required, e.g. redpanda:9092
#   REDPANDA_ADMIN_HOSTS        required, Admin API, e.g. redpanda:9644
#   TOPIC_PARTITIONS            required, partitions per topic
#   TOPIC_REPLICATION_FACTOR    required, 1 for a single local broker
#   TOPIC_RETENTION_MS          required, retention for pipeline topics
#   TOPIC_DLQ_RETENTION_MS      required, retention for content.dlq
#   TOPIC_<NAME>                optional topic-name overrides; defaults are the
#                               contract names (ARCHITECTURE.md section 5)

set -euo pipefail

: "${KAFKA_BROKERS:?KAFKA_BROKERS is required}"
: "${REDPANDA_ADMIN_HOSTS:?REDPANDA_ADMIN_HOSTS is required}"
: "${TOPIC_PARTITIONS:?TOPIC_PARTITIONS is required}"
: "${TOPIC_REPLICATION_FACTOR:?TOPIC_REPLICATION_FACTOR is required}"
: "${TOPIC_RETENTION_MS:?TOPIC_RETENTION_MS is required}"
: "${TOPIC_DLQ_RETENTION_MS:?TOPIC_DLQ_RETENTION_MS is required}"

RPK=(rpk -X "brokers=${KAFKA_BROKERS}" -X "admin.hosts=${REDPANDA_ADMIN_HOSTS}")

log() {
    printf '{"service":"redpanda-init","level":"%s","event":"%s"%s}\n' \
    "$1" "$2" "${3:+,$3}"
}

# name|retention_ms
TOPICS=(
    "${TOPIC_RAW:-content.raw}|${TOPIC_RETENTION_MS}"
    "${TOPIC_NLP_RESULTS:-content.nlp.results}|${TOPIC_RETENTION_MS}"
    "${TOPIC_CV_RESULTS:-content.cv.results}|${TOPIC_RETENTION_MS}"
    "${TOPIC_EMBEDDING_RESULTS:-content.embedding.results}|${TOPIC_RETENTION_MS}"
    "${TOPIC_DECISIONS:-content.decisions}|${TOPIC_RETENTION_MS}"
    "${TOPIC_AUDIT:-content.audit}|${TOPIC_RETENTION_MS}"
    "${TOPIC_GROUND_TRUTH:-content.ground_truth}|${TOPIC_RETENTION_MS}"
    "${TOPIC_DLQ:-content.dlq}|${TOPIC_DLQ_RETENTION_MS}"
)

"${RPK[@]}" cluster config set auto_create_topics_enabled false >/dev/null
log info auto_create_topics_disabled

# Current partition count of a topic, or empty if it does not exist.
current_partitions() {
    "${RPK[@]}" topic list 2>/dev/null \
    | awk -v t="$1" 'NR > 1 && $1 == t { print $2 }'
}

for entry in "${TOPICS[@]}"; do
    topic="${entry%%|*}"
    retention="${entry##*|}"
    existing="$(current_partitions "${topic}")"
    
    if [[ -z "${existing}" ]]; then
        "${RPK[@]}" topic create "${topic}" \
        --partitions "${TOPIC_PARTITIONS}" \
        --replicas "${TOPIC_REPLICATION_FACTOR}" \
        --topic-config "retention.ms=${retention}" \
        --topic-config "cleanup.policy=delete" >/dev/null
        log info topic_created "\"topic\":\"${topic}\",\"partitions\":${TOPIC_PARTITIONS},\"retention_ms\":${retention}"
        continue
    fi
    
    "${RPK[@]}" topic alter-config "${topic}" \
    --set "retention.ms=${retention}" >/dev/null
    
    if (( existing < TOPIC_PARTITIONS )); then
        "${RPK[@]}" topic add-partitions "${topic}" \
        --num "$(( TOPIC_PARTITIONS - existing ))" >/dev/null
        log info topic_partitions_added "\"topic\":\"${topic}\",\"from\":${existing},\"to\":${TOPIC_PARTITIONS}"
        elif (( existing > TOPIC_PARTITIONS )); then
        log warning topic_has_more_partitions_than_configured "\"topic\":\"${topic}\",\"partitions\":${existing},\"configured\":${TOPIC_PARTITIONS}"
    fi
    log info topic_converged "\"topic\":\"${topic}\",\"retention_ms\":${retention}"
done

log info topics_ready "\"count\":${#TOPICS[@]}"
