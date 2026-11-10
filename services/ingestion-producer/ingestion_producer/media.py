# services/ingestion-producer/ingestion_producer/media.py
"""Media upload to S3-compatible object storage (ADR-0003).

`S3MediaStore` wraps a synchronous boto3 client and runs calls in a worker
thread so the event loop never blocks. Every failure surfaces as
`MediaStoreError`, which the pipeline retries.
"""

import asyncio
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from safestream_common.config import ObjectStorageSettings


class MediaStoreError(Exception):
    """An object storage failed."""


class MediaStore(Protocol):
    bucket: str

    async def put(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str,
        metadata: dict[str, str],
    ) -> None: ...

    async def ready(self) -> bool: ...


def object_key(content_id: UUID, extension: str, when: datetime) -> str:
    """`YYYY/MM/DD/<content_id>.<ext>`: date-partitioned, unique per item."""
    return f"{when:%Y/%m/%d}/{content_id}.{extension}"


def media_ref(bucket: str, key: str) -> str:
    return f"s3://{bucket}/{key}"


class S3MediaStore:
    def __init__(self, client: Any, bucket: str) -> None:
        self._client = client
        self.bucket = bucket

    @classmethod
    def from_settings(cls, settings: ObjectStorageSettings) -> "S3MediaStore":
        config = Config(
            s3={
                "addressing_style": "path"
                if settings.force_path_style
                else "auto"
            },
            retries={"max_attempts": 2, "mode": "standard"},
            connect_timeout=3,
            read_timeout=10,
            # Checksums only where the API required them: keeps the client
            # compatible with S3-compatible stores as well as AWS S3.
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        )
        client = boto3.client(
            "s3",
            endpoint_url=settings.endpoint_url,
            region_name=settings.region,
            aws_access_key_id=settings.access_key_id.get_secret_value(),
            aws_secret_access_key=settings.secret_access_key.get_secret_value(),
            config=config,
        )
        return cls(client, settings.bucket_raw_media)

    async def put(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str,
        metadata: dict[str, str],
    ) -> None:
        try:
            await asyncio.to_thread(
                self._client.put_object,
                Bucket=self.bucket,
                Key=key,
                Body=data,
                ContentType=content_type,
                Metadata=metadata,
            )
        except (BotoCoreError, ClientError) as exc:
            raise MediaStoreError(f"put {self.bucket}/{key}: {exc}") from exc

    async def ready(self) -> bool:
        """The bucket exists and our credentials may list it."""
        try:
            await asyncio.to_thread(
                self._client.head_bucket, Bucket=self.bucket
            )
        except (BotoCoreError, ClientError):
            return False
        return True
