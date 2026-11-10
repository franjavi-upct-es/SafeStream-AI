# ADR-0012: Build MinIO from upstream source for local development

- **Status:** Proposed
- **Date:** 2026-11-09
- **Related:** ADR-0003; ARCHITECTURE.md §3, §10;
  `infra/docker/minio/Dockerfile`

## Context

The locked stack names MinIO as local object storage. In October 2025 MinIO
stopped publishing free container images; the `minio/minio` and `minio/mc`
repositories no longer resolve on Docker Hub (verified 2026-11-06: HTTP 404),
and `quay.io/minio/*` requires authentication. Reports also note that the last
published image carried a high-severity CVE (GHSA-jjjj-jwhf-8rgr) whose fix
requires rebuilding from source. The newest upstream source tags are
`RELEASE.2025-10-15T17-29-55Z` (server) and `RELEASE.2025-08-13T08-35-41Z`
(`mc`).

Production uses Amazon S3, so this affects local development and CI only.

## Decision

Build MinIO and `mc` from their pinned upstream release tags in a multi-stage
Dockerfile (`infra/docker/minio/Dockerfile`): `go install module@tag` through
the Go module proxy, with checksum-database verification, release stamping via
`-ldflags`, and an Alpine runtime running as a non-root user. Compose builds it
as `safestream/minio:<release>`; the `minio-init` job reuses the same image for
`mc`.

## Consequences

- No dependency on a vendor registry; the build is reproducible from tags.
- First build compiles both binaries (a few minutes); CI caches layers through
  the GitHub Actions cache, local Docker caches them after the first build.
- Upstream community development is in maintenance mode, so security fixes may
  stop. Revisit if a CVE affects local use, or before any non-local use.
- The image is AGPL-3.0 software run unmodified as a separate process and is not
  distributed; this does not affect SafeStream's own licence.
- Code depends only on the S3 API (`boto3`, `ObjectStorageSettings`), so the
  server can be replaced without code changes.

## Alternatives considered

- **Another S3-compatible server** (Garage, SeaweedFS, RustFS, Versity Gateway):
  maintained images, but changes a locked stack choice. This is the natural
  successor if this ADR is rejected; only Compose and the init script would
  change.
- **Third-party MinIO images** (hardened-image vendors, community rebuilds):
  convenient, but trust and continuity depend on a third party; at least one
  such vendor announced its own shutdown in 2026.
- **Pin the last image by digest from a mirror cache**: works only while a cache
  still holds it, and keeps the known CVE.
