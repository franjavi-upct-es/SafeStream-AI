#!/bin/sh
# infra/scripts/init-buckets.sh
# Idempotently creates the MinIO buckets and the least-privilege identity used
# by ingestion-producer (ARCHITECTURE.md section 7).
#
# Runs inside the safestream/minio image (needs `mc`, POSIX sh only) as the
# one-shot `minio-init` Compose service. Safe to re-run: buckets are created
# with --ignore-existing, the policy is overwritten in place and the user's
# secret is re-applied.
#
# Configuration (environment):
#   MINIO_ENDPOINT                      required, e.g. http://minio:9000
#   MINIO_ROOT_USER / MINIO_ROOT_PASSWORD   required, admin credentials
#   S3_BUCKET_RAW_MEDIA                 required
#   S3_BUCKET_QUARANTINE                required
#   S3_BUCKET_EXPORTS                   required
#   PRODUCER_S3_ACCESS_KEY_ID           required, producer identity
#   PRODUCER_S3_SECRET_ACCESS_KEY       required

set -eu

: "${MINIO_ENDPOINT:?MINIO_ENDPOINT is required}"
: "${MINIO_ROOT_USER:?MINIO_ROOT_USER is required}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD is required}"
: "${S3_BUCKET_RAW_MEDIA:?S3_BUCKET_RAW_MEDIA is required}"
: "${S3_BUCKET_QUARANTINE:?S3_BUCKET_QUARANTINE is required}"
: "${S3_BUCKET_EXPORTS:?S3_BUCKET_EXPORTS is required}"
: "${PRODUCER_S3_ACCESS_KEY_ID:?PRODUCER_S3_ACCESS_KEY_ID is required}"
: "${PRODUCER_S3_SECRET_ACCESS_KEY:?PRODUCER_S3_SECRET_ACCESS_KEY is required}"

export MC_CONFIG_DIR="${MC_CONFIG_DIR:-/tmp/.mc}"
ALIAS=safestream
PRODUCER_POLICY=safestream-ingestion-producer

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

# The producer may only list the raw-media bucket (readiness probe) and write
# objects into it. It cannot read, delete or touch any other bucket.
policy_file="$(mktemp)"
trap 'rm -f "${policy_file}"' EXIT
cat >"${policy_file}" <<EOF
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
      "Action": ["s3:PutObject"],
      "Resource": ["arn:aws:s3:::${S3_BUCKET_RAW_MEDIA}/*"]
    }
  ]
}
EOF

mc admin policy create "${ALIAS}" "${PRODUCER_POLICY}" "${policy_file}" >/dev/null
mc admin user add "${ALIAS}" \
  "${PRODUCER_S3_ACCESS_KEY_ID}" "${PRODUCER_S3_SECRET_ACCESS_KEY}" >/dev/null

if mc admin user info "${ALIAS}" "${PRODUCER_S3_ACCESS_KEY_ID}" |
  grep -q "PolicyName: .*${PRODUCER_POLICY}"; then
  log info policy_already_attached "\"policy\":\"${PRODUCER_POLICY}\""
else
  mc admin policy attach "${ALIAS}" "${PRODUCER_POLICY}" \
    --user "${PRODUCER_S3_ACCESS_KEY_ID}" >/dev/null
  log info policy_attached "\"policy\":\"${PRODUCER_POLICY}\""
fi

log info object_storage_ready
