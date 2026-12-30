#!/bin/sh
# infra/scripts/init-buckets.sh
# Idempotently creates the MinIO buckets and the least-privilege identities
# used by the services (ARCHITECTURE.md section 7):
#   ingestion-producer  list + put on raw-media
#   cv-worker           list + get on raw-media
#   api-gateway         list + get on raw-media, put on raw-media/api/ (uploads)
#   mlflow              list + get + put + delete on its own bucket
#
# It also makes raw-media and quarantine objects expire after
# RETENTION_CONTENT_DAYS, like the text of the same age (ADR-0022).
#
# Runs inside the safestream/minio image (needs `mc`, POSIX sh only) as the
# one-shot `minio-init` Compose service. Safe to re-run: buckets are created
# with --ignore-existing, policies are overwritten in place and secrets are
# re-applied.
#
# Configuration (environment):
#   MINIO_ENDPOINT                          required, e.g. http://minio:9000
#   MINIO_ROOT_USER / MINIO_ROOT_PASSWORD   required, admin credentials
#   S3_BUCKET_RAW_MEDIA                     required
#   S3_BUCKET_QUARANTINE                    required
#   S3_BUCKET_EXPORTS                       required
#   S3_BUCKET_MLFLOW                        required
#   RETENTION_CONTENT_DAYS                  required
#   PRODUCER_S3_ACCESS_KEY_ID / PRODUCER_S3_SECRET_ACCESS_KEY   required
#   CV_S3_ACCESS_KEY_ID / CV_S3_SECRET_ACCESS_KEY               required
#   GATEWAY_S3_ACCESS_KEY_ID / GATEWAY_S3_SECRET_ACCESS_KEY     required
#   MLFLOW_S3_ACCESS_KEY_ID / MLFLOW_S3_SECRET_ACCESS_KEY       required

set -eu

: "${MINIO_ENDPOINT:?MINIO_ENDPOINT is required}"
: "${MINIO_ROOT_USER:?MINIO_ROOT_USER is required}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD is required}"
: "${S3_BUCKET_RAW_MEDIA:?S3_BUCKET_RAW_MEDIA is required}"
: "${S3_BUCKET_QUARANTINE:?S3_BUCKET_QUARANTINE is required}"
: "${S3_BUCKET_EXPORTS:?S3_BUCKET_EXPORTS is required}"
: "${S3_BUCKET_MLFLOW:?S3_BUCKET_MLFLOW is required}"
: "${RETENTION_CONTENT_DAYS:?RETENTION_CONTENT_DAYS is required}"
: "${PRODUCER_S3_ACCESS_KEY_ID:?PRODUCER_S3_ACCESS_KEY_ID is required}"
: "${PRODUCER_S3_SECRET_ACCESS_KEY:?PRODUCER_S3_SECRET_ACCESS_KEY is required}"
: "${CV_S3_ACCESS_KEY_ID:?CV_S3_ACCESS_KEY_ID is required}"
: "${CV_S3_SECRET_ACCESS_KEY:?CV_S3_SECRET_ACCESS_KEY is required}"
: "${GATEWAY_S3_ACCESS_KEY_ID:?GATEWAY_S3_ACCESS_KEY_ID is required}"
: "${GATEWAY_S3_SECRET_ACCESS_KEY:?GATEWAY_S3_SECRET_ACCESS_KEY is required}"
: "${MLFLOW_S3_ACCESS_KEY_ID:?MLFLOW_S3_ACCESS_KEY_ID is required}"
: "${MLFLOW_S3_SECRET_ACCESS_KEY:?MLFLOW_S3_SECRET_ACCESS_KEY is required}"

export MC_CONFIG_DIR="${MC_CONFIG_DIR:-/tmp/.mc}"
ALIAS=safestream

log() {
  printf '{"service":"minio-init","level":"%s","event":"%s"%s}\n' \
    "$1" "$2" "${3:+,$3}"
}

mc alias set "${ALIAS}" "${MINIO_ENDPOINT}" \
  "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >/dev/null

for bucket in "${S3_BUCKET_RAW_MEDIA}" "${S3_BUCKET_QUARANTINE}" \
  "${S3_BUCKET_EXPORTS}" "${S3_BUCKET_MLFLOW}"; do
  mc mb --ignore-existing "${ALIAS}/${bucket}" >/dev/null
  log info bucket_ready "\"bucket\":\"${bucket}\""
done

work_dir="$(mktemp -d)"
trap 'rm -rf "${work_dir}"' EXIT

# `import` replaces the bucket's whole lifecycle, so re-runs never pile up.
cat > "${work_dir}/lifecycle.json" <<EOF
{
  "Rules": [
    {
      "ID": "content-retention",
      "Status": "Enabled",
      "Filter": { "Prefix": "" },
      "Expiration": { "Days": ${RETENTION_CONTENT_DAYS} }
    }
  ]
}
EOF
for bucket in "${S3_BUCKET_RAW_MEDIA}" "${S3_BUCKET_QUARANTINE}"; do
  mc ilm rule import "${ALIAS}/${bucket}" < "${work_dir}/lifecycle.json" >/dev/null
  log info retention_set "\"bucket\":\"${bucket}\",\"days\":${RETENTION_CONTENT_DAYS}"
done

# raw_media_policy <object action> -> policy JSON on stdout. Every identity may
# list raw-media (readiness probes); the object action is the only grant on
# its contents.
raw_media_policy() {
  cat <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": ["arn:aws:s3:::${S3_BUCKET_RAW_MEDIA}"]
    },
    {
      "Effect": "Allow",
      "Action": ["$1"],
      "Resource": ["arn:aws:s3:::${S3_BUCKET_RAW_MEDIA}/*"]
    }
  ]
}
EOF
}

# gateway_policy -> policy JSON: read anything in raw-media (the triage view
# shows images), write only under raw-media/api/ (uploads).
gateway_policy() {
  cat <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": ["arn:aws:s3:::${S3_BUCKET_RAW_MEDIA}"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::${S3_BUCKET_RAW_MEDIA}/*"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject"],
      "Resource": ["arn:aws:s3:::${S3_BUCKET_RAW_MEDIA}/api/*"]
    }
  ]
}
EOF
}

# mlflow_policy -> policy JSON: full use of the artifact bucket, nothing else.
mlflow_policy() {
  cat <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": ["arn:aws:s3:::${S3_BUCKET_MLFLOW}"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject", "s3:PutObject", "s3:DeleteObject",
        "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"
      ],
      "Resource": ["arn:aws:s3:::${S3_BUCKET_MLFLOW}/*"]
    }
  ]
}
EOF
}

# ensure_identity <policy name> <object action | gateway | mlflow> <access key> <secret key>
ensure_identity() {
  policy="$1"
  file="${work_dir}/${policy}.json"
  case "$2" in
    gateway) gateway_policy > "${file}" ;;
    mlflow) mlflow_policy > "${file}" ;;
    *) raw_media_policy "$2" > "${file}" ;;
  esac
  mc admin policy create "${ALIAS}" "${policy}" "${file}" >/dev/null
  mc admin user add "${ALIAS}" "$3" "$4" >/dev/null
  if mc admin user info "${ALIAS}" "$3" | grep -q "PolicyName: .*${policy}"; then
    log info policy_already_attached "\"policy\":\"${policy}\""
  else
    mc admin policy attach "${ALIAS}" "${policy}" --user "$3" >/dev/null
    log info policy_attached "\"policy\":\"${policy}\""
  fi
}

ensure_identity safestream-ingestion-producer s3:PutObject \
  "${PRODUCER_S3_ACCESS_KEY_ID}" "${PRODUCER_S3_SECRET_ACCESS_KEY}"
ensure_identity safestream-cv-worker s3:GetObject \
  "${CV_S3_ACCESS_KEY_ID}" "${CV_S3_SECRET_ACCESS_KEY}"
ensure_identity safestream-api-gateway gateway \
  "${GATEWAY_S3_ACCESS_KEY_ID}" "${GATEWAY_S3_SECRET_ACCESS_KEY}"
ensure_identity safestream-mlflow mlflow \
  "${MLFLOW_S3_ACCESS_KEY_ID}" "${MLFLOW_S3_SECRET_ACCESS_KEY}"

log info object_storage_ready
