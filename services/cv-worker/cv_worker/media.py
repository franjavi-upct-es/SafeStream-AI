# services/cv-worker/cv_worker/media.py
"""Read image bytes referenced by `payload.media_ref`.

Guards, each a permanent failure (straight to the DLQ):
  * only the configured raw-media bucket may be read, so a crafted event
    cannot make the worker fetch arbitrary objects;
  * objects above `max_bytes` are refused before their body is downloaded;
  * a missing object stays missing.

Network and server errors are transient (`MediaReadError`) and retried.
"""

import asyncio
from typing import Any, Protocol

from botocore.exceptions import BotoCoreError, ClientError

from safestream_common.config import ObjectStorageSettings
from safestream_common.consumer import PermanentError
from safestream_common.s3 import create_s3_client, parse_s3_uri

_NOT_FOUND = {"NoSuchKey", "404", "NotFound"}


class MediaReadError(Exception):
    """Transient object storage failure."""


class MediaReader(Protocol):
    async def read(self, media_ref: str) -> bytes: ...

    async def ready(self) -> bool: ...


class S3MediaReader:
    def __init__(
        self, client: Any, *, allowed_bucket: str, max_bytes: int
    ) -> None:
        self._client = client
        self._bucket = allowed_bucket
        self._max_bytes = max_bytes

    @classmethod
    def from_settings(
        cls, settings: ObjectStorageSettings, *, max_bytes: int
    ) -> "S3MediaReader":
        return cls(
            create_s3_client(settings),
            allowed_bucket=settings.bucket_raw_media,
            max_bytes=max_bytes,
        )

    def _get(self, key: str) -> bytes:
        response = self._client.get_object(Bucket=self._bucket, Key=key)
        body = response["Body"]
        try:
            length = int(response.get("ContentLength", 0))
            if length > self._max_bytes:
                raise PermanentError(
                    "media_too_large",
                    f"{length} bytes exceeds {self._max_bytes}",
                )
            data: bytes = body.read(self._max_bytes + 1)
            if len(data) > self._max_bytes:
                raise PermanentError(
                    "media_too_large", f"body exceeds {self._max_bytes}"
                )
            return data
        finally:
            body.close()

    async def read(self, media_ref: str) -> bytes:
        try:
            bucket, key = parse_s3_uri(media_ref)
        except ValueError as exc:
            raise PermanentError("invalid_media_ref", str(exc)) from exc
        if bucket != self._bucket:
            raise PermanentError(
                "media_bucket_not_allowed",
                f"bucket {bucket!r} is not the raw-media bucket {self._bucket!r}",
            )
        try:
            return await asyncio.to_thread(self._get, key)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in _NOT_FOUND:
                raise PermanentError("media_not_found", media_ref) from exc
            raise MediaReadError(f"get {media_ref}: {code or exc}") from exc
        except BotoCoreError as exc:
            raise MediaReadError(f"get {media_ref}: {exc}") from exc

    async def ready(self) -> bool:
        try:
            await asyncio.to_thread(
                self._client.head_bucket, Bucket=self._bucket
            )
        except (BotoCoreError, ClientError):
            return False
        return True
