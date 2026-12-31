#!/usr/bin/env bash
# infra/scripts/check-image-sources.sh
# Verifies that every image built from this repository contains exactly the
# checked-out source of our Python packages (every *.py file, by content).
#
# Guards against stale builds: uv reuses a cached wheel of a local package
# unless its pyproject.toml changes, so a misconfigured cache can ship old
# code without any build error.
#
# Usage: infra/scripts/check-image-sources.sh   (from the repository root,
#        after `docker compose build`; reads SAFESTREAM_IMAGE_TAG)

set -euo pipefail

: "${SAFESTREAM_IMAGE_TAG:?SAFESTREAM_IMAGE_TAG is required}"
SITE_PACKAGES=/opt/venv/lib/python3.12/site-packages

# image -> package directories (relative to the repository root)
declare -A PACKAGES=(
  [db-migrate]="shared/python/safestream_common shared/db/safestream_db"
  [ingestion-producer]="shared/python/safestream_common services/ingestion-producer/ingestion_producer"
  [nlp-worker]="shared/python/safestream_common shared/db/safestream_db ml/safestream_ml services/nlp-worker/nlp_worker"
  [cv-worker]="shared/python/safestream_common shared/db/safestream_db ml/safestream_ml services/cv-worker/cv_worker"
  [embedding-worker]="shared/python/safestream_common shared/db/safestream_db shared/vectors/safestream_vectors ml/safestream_ml services/embedding-worker/embedding_worker"
  [decision-engine]="shared/python/safestream_common shared/db/safestream_db services/decision-engine/decision_engine"
  [api-gateway]="shared/python/safestream_common shared/db/safestream_db shared/vectors/safestream_vectors services/api-gateway/api_gateway"
  [mlops-worker]="shared/python/safestream_common shared/db/safestream_db ml/safestream_ml services/mlops-worker/mlops_worker"
)

# Digest of every .py under <package>, run from the package's parent dir.
# Single quotes on purpose: expanded later by `sh -c`, locally or in the image.
# shellcheck disable=SC2016
DIGEST='find "$0" -name "*.py" -not -path "*/__pycache__/*" | LC_ALL=C sort | xargs sha256sum | sha256sum | cut -c1-16'

status=0
for image in "${!PACKAGES[@]}"; do
  for dir in ${PACKAGES[$image]}; do
    package="$(basename "${dir}")"
    expected="$(cd "$(dirname "${dir}")" && sh -c "${DIGEST}" "${package}")"
    actual="$(docker run --rm --entrypoint sh "safestream/${image}:${SAFESTREAM_IMAGE_TAG}" \
      -c "cd ${SITE_PACKAGES} && ${DIGEST}" "${package}")"
    if [[ "${expected}" == "${actual}" ]]; then
      printf '%-20s %-22s ok\n' "${image}" "${package}"
    else
      printf '%-20s %-22s STALE (checkout %s, image %s)\n' "${image}" "${package}" "${expected}" "${actual}"
      status=1
    fi
  done
done
exit "${status}"
