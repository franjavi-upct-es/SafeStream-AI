# infra/docker/minio/Dockerfile
# MinIO server + mc client built from pinned upstream source releases.
#
# MinIO stopped publishing free container images in October 2025, and the
# minio/minio repository is gone from Docker Hub (see ADR-0012). The locked
# stack still requires MinIO locally, so we build the last upstream releases
# from source. Local development and CI only: production uses Amazon S3.
#
# Licence: MinIO and mc are AGPL-3.0. We run them unmodified, as separate
# processes, and do not distribute this image.

ARG GO_IMAGE=golang:1.24.11-alpine3.22
ARG RUNTIME_IMAGE=alpine:3.22

FROM ${GO_IMAGE} AS build

ARG MINIO_RELEASE=RELEASE.2025-10-15T17-29-55Z
ARG MC_RELEASE=RELEASE.2025-08-13T08-35-41Z

ENV CGO_ENABLED=0 \
  GOFLAGS=-trimpath \
  GOBIN=/out

# `go install module@<tag>` resolves the release tag through the Go module
# proxy and verifies every module against the checksum database. The -X flags
# stamp the release into the binaries the way upstream's release build does
# (RELEASE.2025-10-15T17-29-55Z -> Version 2025-10-15T17:29:55Z).
RUN --mount=type=cache,target=/root/go/pkg/mod \
  --mount=type=cache,target=/root/.cache/go-build \
  set -eu; \
  stamp() { echo "$1" | sed -E 's/^RELEASE\.//; s/T([0-9]{2})-([0-9]{2})-([0-9]{2})Z$/T\1:\2:\3Z/'; }; \
  go install -ldflags "-s -w \
  -X github.com/minio/minio/cmd.Version=$(stamp "${MINIO_RELEASE}") \
  -X github.com/minio/minio/cmd.ReleaseTag=${MINIO_RELEASE}" \
  "github.com/minio/minio@${MINIO_RELEASE}"; \
  go install -ldflags "-s -w \
  -X github.com/minio/mc/cmd.Version=$(stamp "${MC_RELEASE}") \
  -X github.com/minio/mc/cmd.ReleaseTag=${MC_RELEASE}" \
  "github.com/minio/mc@${MC_RELEASE}"

FROM ${RUNTIME_IMAGE}

ARG MINIO_RELEASE=RELEASE.2025-10-15T17-29-55Z
ARG MC_RELEASE=RELEASE.2025-08-13T08-35-41Z

LABEL org.opencontainers.image.title="safestream-minio" \
  org.opencontainers.image.description="MinIO server and mc built from upstream source for local development" \
  org.opencontainers.image.licenses="AGPL-3.0-only" \
  io.safestream.minio.release="${MINIO_RELEASE}" \
  io.safestream.mc.release="${MC_RELEASE}"

RUN apk add --no-cache ca-certificates tini \
  && addgroup -S minio && adduser -S -G minio -h /data minio \
  && mkdir -p /data && chown minio:minio /data

COPY --from=build /out/minio /out/mc /usr/local/bin/

USER minio
VOLUME ["/data"]
EXPOSE 9000 9001

ENTRYPOINT ["/sbin/tini", "--"]
CMD ["minio", "server", "/data", "--console-address", ":9001"]
