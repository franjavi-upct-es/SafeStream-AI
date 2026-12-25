#!/bin/sh
# infra/scripts/init-buckets.sh
# Idempotently creates the MinIO buckets and the least-privilege identities
# used by the services (ARCHITECTURE.md section 7):
#   ingestion-producer  list + put on raw-media
#   cv-worker           list + get on raw-media
#   api-gateway         list + get on raw-media, put on raw-media/api/ (uploads)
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
#   PRODUCER_S3_ACCESS_KEY_ID / PRODUCER_S3_SECRET_ACCESS_KEY   required
#   CV_S3_ACCESS_KEY_ID / CV_S3_SECRET_ACCESS_KEY               required
#   GATEWAY_S3_ACCESS_KEY_ID / GATEWAY_S3_SECRET_ACCESS_KEY     required

set -eu

: "${MINIO_ENDPOINT:?MINIO_ENDPOINT is required}"
: "${MINIO_ROOT_USER:?MINIO_ROOT_USER is required}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD is required}"
: "${S3_BUCKET_RAW_MEDIA:?S3_BUCKET_RAW_MEDIA is required}"
: "${S3_BUCKET_QUARANTINE:?S3_BUCKET_QUARANTINE is required}"
: "${S3_BUCKET_EXPORTS:?S3_BUCKET_EXPORTS is required}"
: "${PRODUCER_S3_ACCESS_KEY_ID:?PRODUCER_S3_ACCESS_KEY_ID is required}"
: "${PRODUCER_S3_SECRET_ACCESS_KEY:?PRODUCER_S3_SECRET_ACCESS_KEY is required}"
: "${CV_S3_ACCESS_KEY_ID:?CV_S3_ACCESS_KEY_ID is required}"
: "${CV_S3_SECRET_ACCESS_KEY:?CV_S3_SECRET_ACCESS_KEY is required}"
: "${GATEWAY_S3_ACCESS_KEY_ID:?GATEWAY_S3_ACCESS_KEY_ID is required}"
: "${GATEWAY_S3_SECRET_ACCESS_KEY:?GATEWAY_S3_SECRET_ACCESS_KEY is required}"

export MC_CONFIG_DIR="${MC_CONFIG_DIR:-/tmp/.mc}"
ALIAS=safestream

log() {
  printf '{"service":"minio-init","level":"%s","event":"%s"%s}\n' \
    "$1" "$2" "${3:+,$3}"
}

mc alias set "${ALIAS}" "${MINIO_ENDPOINT}" \
  "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >/dev/null

for bucket in "${S3_BUCKET_RAW_MEDIA}" "${S3_BUCKET_QUARANTINE}" "${S3_BUCKET_EXPORTS}"; do
  mc mb --ignore-existing "${ALIAS}/${bucket}" >/dev/null
  log info bucket_ready "\"bucket\":\"${bucket}\""
done

work_dir="$(mktemp -d)"
trap 'rm -rf "${work_dir}"' EXIT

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

# ensure_identity <policy name> <object action | gateway> <access key> <secret key>
ensure_identity() {
  policy="$1"
  file="${work_dir}/${policy}.json"
  if [ "$2" = "gateway" ]; then
    gateway_policy >"${file}"
  else
    raw_media_policy "$2" >"${file}"
  fi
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

log info object_storage_ready
