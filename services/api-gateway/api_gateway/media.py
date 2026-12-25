# services/api-gateway/api_gateway/media.py
"""Images in object storage: uploads for `POST /v1/ingest/image` and reads
for the triage view (`GET /v1/media/{decision_event_id}`).

The gateway's MinIO identity may put under `raw-media/api/` and read
`raw-media` (infra/scripts/init-buckets.sh). Only references into that bucket
are ever read, and only up to `max_bytes`.
"""

import asyncio
from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError

from safestream_common.config import ObjectStorageSettings
from safestream_common.s3 import create_s3_client, parse_s3_uri

API_PREFIX = "api"
_NOT_FOUND = {"NoSuchKey", "404", "NotFound"}

# Magic numbers of the formats we accept; the client's Content-Type is ignored.
_SIGNATURES: tuple[tuple[bytes, int, str, str], ...] = (
    (b"\x89PNG\r\n\x1a\n", 0, "image/png", "png"),
    (b"\xff\xd8\xff", 0, "image/jpeg", "jpg"),
    (b"GIF87a", 0, "image/gif", "gif"),
    (b"GIF89a", 0, "image/gif", "gif"),
    (b"WEBP", 8, "image/webp", "webp"),
)


class MediaUnavailable(Exception):
    """Object storage failed (transient)."""


class MediaNotFound(Exception):
    """The reference is outside the bucket, missing or too large."""


@dataclass(frozen=True, slots=True)
class Media:
    data: bytes
    content_type: str


def sniff_image(data: bytes) -> tuple[str, str] | None:
    """(MIME type, extension) of a supported image, from its first bytes."""
    for magic, offset, mime, ext in _SIGNATURES:
        if data[offset : offset + len(magic)] == magic:
            if mime == "image/webp" and data[:4] != b"RIFF":
                continue
            return mime, ext
    return None


def upload_key(content_id: UUID, version: int, extension: str) -> str:
    return f"{API_PREFIX}/{content_id}/{version}.{extension}"


class MediaStore(Protocol):
    bucket: str

    async def put(
        self, key: str, data: bytes, *, content_type: str
    ) -> str: ...

    async def read(self, media_ref: str) -> Media: ...


class S3MediaStore:
    def __init__(self, client: Any, *, bucket: str, max_bytes: int) -> None:
        self._client = client
        self.bucket = bucket
        self._max_bytes = max_bytes

    @classmethod
    def from_settings(
        cls, settings: ObjectStorageSettings, *, max_bytes: int
    ) -> "S3MediaStore":
        return cls(
            create_s3_client(settings),
            bucket=settings.bucket_raw_media,
            max_bytes=max_bytes,
        )

    async def put(self, key: str, data: bytes, *, content_type: str) -> str:
        try:
            await asyncio.to_thread(
                self._client.put_object,
                Bucket=self.bucket,
                Key=key,
                Body=data,
                ContentType=content_type,
            )
        except (BotoCoreError, ClientError) as exc:
            raise MediaUnavailable(f"put {self.bucket}/{key}: {exc}") from exc
        return f"s3://{self.bucket}/{key}"

    def _get(self, key: str) -> Media:
        response = self._client.get_object(Bucket=self.bucket, Key=key)
        body = response["Body"]
        try:
            if int(response.get("ContentLength", 0)) > self._max_bytes:
                raise MediaNotFound("object too large to serve")
            data: bytes = body.read(self._max_bytes + 1)
        finally:
            body.close()
        if len(data) > self._max_bytes:
            raise MediaNotFound("object too large to serve")
        sniffed = sniff_image(data)
        if sniffed is None:
            raise MediaNotFound("object is not a supported image")
        return Media(data=data, content_type=sniffed[0])

    async def read(self, media_ref: str) -> Media:
        try:
            bucket, key = parse_s3_uri(media_ref)
        except ValueError as exc:
            raise MediaNotFound(str(exc)) from exc
        if bucket != self.bucket:
            raise MediaNotFound("reference outside the raw-media bucket")
        try:
            return await asyncio.to_thread(self._get, key)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in _NOT_FOUND:
                raise MediaNotFound(media_ref) from exc
            raise MediaUnavailable(str(exc)) from exc
        except BotoCoreError as exc:
            raise MediaUnavailable(str(exc)) from exc
