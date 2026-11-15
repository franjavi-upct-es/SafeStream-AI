# shared/python/safestream_common/s3.py
"""S3 client factory shared by services that touch object storage.

Needs the `s3` extra (`safestream-common[s3]`, i.e. boto3); services without
object storage never import it. One factory keeps every client on the same
compatibility settings for MinIO and AWS S3.
"""

from typing import Any

from safestream_common.config import ObjectStorageSettings


def create_s3_client(settings: ObjectStorageSettings) -> Any:
    import boto3
    from botocore.config import Config

    config = Config(
        s3={
            "addressing_style": "path" if settings.force_path_style else "auto"
        },
        retries={"max_attempts": 2, "mode": "standard"},
        connect_timeout=3,
        read_timeout=10,
        # Checksums only where the API requires them: compatible with
        # S3-compatible stores as well as AWS S3.
        request_checksum_calculation="when_required",
        response_checksum_validation="when_required",
    )
    return boto3.client(
        "s3",
        endpoint_url=settings.endpoint_url,
        region_name=settings.region,
        aws_access_key_id=settings.access_key_id.get_secret_value(),
        aws_secret_access_key=settings.secret_access_key.get_secret_value(),
        config=config,
    )


def parse_s3_uri(uri: str) -> tuple[str, str]:
    """`s3://bucket/key` -> (bucket, key)."""
    if not uri.startswith("s3://"):
        raise ValueError(f"not an s3:// URI: {uri!r}")
    bucket, _, key = uri.removeprefix("s3://").partition("/")
    if not bucket or not key:
        raise ValueError(f"s3 URI needs a bucket and a key: {uri!r}")
    return bucket, key
