# services/cv-worker/tests/test_cv_worker.py
"""cv-worker: media guards, image adapter, and the app end to end."""

import io
import logging
import os
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import boto3
import pytest
from botocore.response import StreamingBody
from botocore.stub import Stubber
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from PIL import Image

from cv_worker.app import create_app
from cv_worker.config import AppSettings, WorkerSettings
from cv_worker.media import MediaReadError, S3MediaReader
from cv_worker.model import load_image_predict
from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    ObjectStorageSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_common.consumer import PermanentError
from safestream_common.schemas import (
    ContentEvent,
    DlqEnvelope,
    ModelResult,
    parse,
)
from safestream_common.testing import (
    FakeConsumerBackend,
    FakeProducerBackend,
    InMemoryResultRepository,
    record_of,
)
from safestream_db.settings import DatabaseSettings
from safestream_ml.config import load_models_config
from safestream_ml.testing import write_tiny_models

os.environ.setdefault("HF_HUB_DISABLE_PROGRESS_BARS", "1")
os.environ.setdefault("TRANSFORMERS_VERBOSITY", "error")


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    logging.getLogger().handlers = []


@pytest.fixture(scope="module")
def models_yaml(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return write_tiny_models(tmp_path_factory.mktemp("models"))


def png(size: tuple[int, int] = (48, 32)) -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", size, (120, 30, 200)).save(buffer, format="PNG")
    return buffer.getvalue()


class FakeMedia:
    def __init__(self, objects: dict[str, bytes] | None = None) -> None:
        self.objects = objects or {}
        self.healthy = True

    async def read(self, media_ref: str) -> bytes:
        if media_ref not in self.objects:
            raise PermanentError("media_not_found", media_ref)
        return self.objects[media_ref]

    async def ready(self) -> bool:
        return self.healthy


# -- media reader -----------------------------------------------------------------


def stubbed_reader(max_bytes: int = 1_000) -> tuple[S3MediaReader, Stubber]:
    client = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="t",
        aws_secret_access_key="t",
        endpoint_url="http://minio.invalid:9000",
    )
    return S3MediaReader(
        client, allowed_bucket="raw-media", max_bytes=max_bytes
    ), Stubber(client)


def body(data: bytes) -> StreamingBody:
    return StreamingBody(io.BytesIO(data), len(data))


async def test_reader_returns_object_bytes() -> None:
    reader, stub = stubbed_reader()
    stub.add_response(
        "get_object",
        {"Body": body(b"img"), "ContentLength": 3},
        {"Bucket": "raw-media", "Key": "2026/a.png"},
    )
    with stub:
        assert await reader.read("s3://raw-media/2026/a.png") == b"img"


@pytest.mark.parametrize(
    ("ref", "error_type"),
    [
        ("s3://other-bucket/a.png", "media_bucket_not_allowed"),
        ("http://raw-media/a.png", "invalid_media_ref"),
        ("s3://raw-media", "invalid_media_ref"),
    ],
)
async def test_reader_refuses_foreign_or_malformed_refs(
    ref: str, error_type: str
) -> None:
    reader, _ = stubbed_reader()
    with pytest.raises(PermanentError) as info:
        await reader.read(ref)
    assert info.value.error_type == error_type


async def test_reader_refuses_oversized_objects_by_length() -> None:
    reader, stub = stubbed_reader(max_bytes=10)
    stub.add_response(
        "get_object",
        {"Body": body(b"x" * 11), "ContentLength": 11},
        {"Bucket": "raw-media", "Key": "big.png"},
    )
    with stub, pytest.raises(PermanentError) as info:
        await reader.read("s3://raw-media/big.png")
    assert info.value.error_type == "media_too_large"


async def test_missing_objects_are_permanent_other_errors_transient() -> None:
    reader, stub = stubbed_reader()
    stub.add_client_error(
        "get_object", service_error_code="NoSuchKey", http_status_code=404
    )
    stub.add_client_error(
        "get_object", service_error_code="SlowDown", http_status_code=503
    )
    with stub:
        with pytest.raises(PermanentError) as info:
            await reader.read("s3://raw-media/gone.png")
        assert info.value.error_type == "media_not_found"
        with pytest.raises(MediaReadError, match="SlowDown"):
            await reader.read("s3://raw-media/busy.png")


async def test_reader_readiness_uses_head_bucket() -> None:
    reader, stub = stubbed_reader()
    stub.add_response("head_bucket", {}, {"Bucket": "raw-media"})
    stub.add_client_error(
        "head_bucket", http_status_code=403, service_error_code="403"
    )
    with stub:
        assert await reader.ready() is True
        assert await reader.ready() is False


def test_reader_from_settings_uses_the_raw_media_bucket() -> None:
    reader = S3MediaReader.from_settings(
        ObjectStorageSettings(
            endpoint_url="http://minio:9000",
            region="us-east-1",
            access_key_id="cv",  # type: ignore[arg-type]
            secret_access_key="s",  # type: ignore[arg-type]
            bucket_raw_media="media",
        ),
        max_bytes=5,
    )
    assert reader._bucket == "media" and reader._max_bytes == 5


# -- image adapter ----------------------------------------------------------------


async def test_adapter_scores_images_and_rejects_undecodable_bytes(
    models_yaml: Path,
) -> None:
    media = FakeMedia(
        {"s3://raw-media/ok.png": png(), "s3://raw-media/bad.png": b"nope"}
    )
    predict = await load_image_predict(
        load_models_config(models_yaml).require("cv"), media, max_pixels=10_000
    )

    ok = await predict(
        ContentEvent.new_image("s3://raw-media/ok.png", source="image-dataset")
    )
    assert list(ok.scores or {}) == ["nsfw"]

    with pytest.raises(PermanentError) as info:
        await predict(
            ContentEvent.new_image(
                "s3://raw-media/bad.png", source="image-dataset"
            )
        )
    assert info.value.error_type == "invalid_image"

    media.objects["s3://raw-media/huge.png"] = png((200, 200))
    with pytest.raises(PermanentError, match="exceeds"):
        await predict(
            ContentEvent.new_image(
                "s3://raw-media/huge.png", source="image-dataset"
            )
        )


# -- app ----------------------------------------------------------------------------


def settings(models_yaml: Path) -> AppSettings:
    return AppSettings(
        service=ServiceSettings(service_name="cv-worker"),
        kafka=KafkaSettings(
            bootstrap_servers="unused:9092", client_id="cv-worker"
        ),
        consumer=ConsumerSettings(group_id="cv-worker", retry_attempts=1),
        database=DatabaseSettings(
            host="unused",
            port=5432,
            db="x",
            user="x",
            password="x",  # type: ignore[arg-type]
        ),
        storage=ObjectStorageSettings(
            endpoint_url="http://unused:9000",
            region="us-east-1",
            access_key_id="cv",  # type: ignore[arg-type]
            secret_access_key="s",  # type: ignore[arg-type]
        ),
        topics=TopicSettings(),
        worker=WorkerSettings(http_port=8080, models_config_path=models_yaml),
    )


def wait_until(predicate: Any, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


def test_worker_scores_images_and_dead_letters_missing_media(
    models_yaml: Path,
) -> None:
    present = ContentEvent.new_image(
        "s3://raw-media/ok.png", source="image-dataset"
    )
    missing = ContentEvent.new_image(
        "s3://raw-media/gone.png", source="image-dataset"
    )
    text = ContentEvent.new_text("hello", source="api")
    producer = FakeProducerBackend()
    consumer = FakeConsumerBackend(
        batches=[[record_of(present), record_of(missing), record_of(text)]]
    )
    repo = InMemoryResultRepository()
    media = FakeMedia({"s3://raw-media/ok.png": png()})
    app = create_app(
        settings(models_yaml),
        producer_backend=producer,
        consumer_backend=consumer,
        repository=repo,
        repository_ping=repo.ping,
        media=media,
        tracer_provider=TracerProvider(),
    )

    with TestClient(app) as client:
        wait_until(
            lambda: (
                client.get("/status")
                .json()
                .get("consumer", {})
                .get("received")
                == 3
            )
        )
        status = client.get("/status").json()
        checks = client.get("/readyz").json()["checks"]
        media.healthy = False
        storage_down = client.get("/readyz").json()["checks"]["object_storage"]

    assert checks == {
        "model": "ok",
        "results_topic": "ok",
        "database": "ok",
        "object_storage": "ok",
        "consumer": "ok",
    }
    assert storage_down == "failed"
    assert status["inference"] == {
        "processed": 1,
        "skipped": 1,
        "duplicates": 0,
        "inference_ms": status["inference"]["inference_ms"],
    }
    [message] = producer.on("content.cv.results")
    result = parse(ModelResult, message["value"])
    assert result.worker == "cv" and result.content_id == present.content_id
    [dlq] = producer.on("content.dlq")
    envelope = parse(DlqEnvelope, dlq["value"])
    assert envelope.error.type == "media_not_found"
    assert envelope.content_id == missing.content_id
    assert envelope.attempts == 1
    assert producer.on("content.decisions") == []
