# services/ingestion-producer/tests/test_media.py
"""Object keys, S3 URIs and the boto3-backed media store."""

from datetime import UTC, datetime
from uuid import UUID

import boto3
import pytest
from botocore.stub import Stubber

from ingestion_producer.media import (
    MediaStoreError,
    S3MediaStore,
    media_ref,
    object_key,
)
from safestream_common.config import ObjectStorageSettings
from safestream_common.schemas import ContentEvent, schema_errors

CID = UUID("3f2b8c1e-9a4d-4e6b-8f0a-1c2d3e4f5a6b")


def stubbed_store() -> tuple[S3MediaStore, Stubber]:
    client = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        endpoint_url="http://minio.invalid:9000",
    )
    return S3MediaStore(client, "raw-media"), Stubber(client)


def test_object_key_is_date_partitioned() -> None:
    when = datetime(2026, 1, 9, 23, 59, tzinfo=UTC)
    assert object_key(CID, "png", when) == f"2026/01/09/{CID}.png"


def test_media_ref_satisfies_the_content_event_schema() -> None:
    ref = media_ref("raw-media", object_key(CID, "png", datetime.now(UTC)))
    event = ContentEvent.new_image(ref, source="image-dataset")
    assert ref.startswith("s3://raw-media/")
    assert schema_errors("content_event", event.to_document()) == []


async def test_put_sends_body_type_and_metadata() -> None:
    store, stub = stubbed_store()
    stub.add_response(
        "put_object",
        {},
        {
            "Bucket": "raw-media",
            "Key": "k.png",
            "Body": b"data",
            "ContentType": "image/png",
            "Metadata": {"sha256": "abc"},
        },
    )
    with stub:
        await store.put(
            "k.png",
            b"data",
            content_type="image/png",
            metadata={"sha256": "abc"},
        )
    stub.assert_no_pending_responses()


async def test_put_wraps_client_errors() -> None:
    store, stub = stubbed_store()
    stub.add_client_error("put_object", service_error_code="SlowDown")
    with stub, pytest.raises(MediaStoreError, match="raw-media/k.png"):
        await store.put("k.png", b"d", content_type="image/png", metadata={})


async def test_ready_reflects_head_bucket() -> None:
    store, stub = stubbed_store()
    stub.add_response("head_bucket", {}, {"Bucket": "raw-media"})
    stub.add_client_error(
        "head_bucket", service_error_code="403", http_status_code=403
    )
    with stub:
        assert await store.ready() is True
        assert await store.ready() is False


def test_from_settings_uses_path_style_and_explicit_credentials() -> None:
    settings = ObjectStorageSettings(
        endpoint_url="http://minio:9000",
        region="us-east-1",
        access_key_id="producer",  # type: ignore[arg-type]
        secret_access_key="secret",  # type: ignore[arg-type]
        bucket_raw_media="media-bucket",
    )

    store = S3MediaStore.from_settings(settings)

    client = store._client
    assert store.bucket == "media-bucket"
    assert client.meta.endpoint_url == "http://minio:9000"
    assert client.meta.config.s3["addressing_style"] == "path"
    creds = client._request_signer._credentials
    assert creds.access_key == "producer"
