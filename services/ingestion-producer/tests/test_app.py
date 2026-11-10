# services/ingestion-producer/tests/test_app.py
"""HTTP surface and lifecycle, with Kafka and object storage faked."""

import logging
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from conftest import make_settings
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from producer_fakes import FakeKafka, FakeMedia

from ingestion_producer.app import build_sources, create_app
from ingestion_producer.sources import (
    ImageDirectorySource,
    JigsawCsvSource,
    SyntheticImageSource,
    SyntheticTextSource,
)
from safestream_common.schemas import ContentEvent, parse


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    logging.getLogger().handlers = []


def wait_until(predicate: object, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():  # type: ignore[operator]
            return
        time.sleep(0.01)
    raise AssertionError("condition not met in time")


def client(
    kafka: FakeKafka,
    media: FakeMedia,
    tracer_provider: TracerProvider,
    **producer: object,
) -> TestClient:
    app = create_app(
        make_settings(**producer),
        kafka_backend=kafka,
        media_store=media,
        tracer_provider=tracer_provider,
    )
    return TestClient(app)


def test_healthz_is_always_ok(
    kafka: FakeKafka, media: FakeMedia, tracer_provider: TracerProvider
) -> None:
    with client(kafka, media, tracer_provider, max_events=1) as c:
        assert c.get("/healthz").json() == {"status": "ok"}


def test_ready_when_topic_bucket_and_loop_are_fine(
    kafka: FakeKafka, media: FakeMedia, tracer_provider: TracerProvider
) -> None:
    with client(kafka, media, tracer_provider, max_events=1) as c:
        response = c.get("/readyz")
        assert response.status_code == 200
        assert response.json()["checks"] == {
            "kafka": "ok",
            "object_storage": "ok",
            "pipeline": "ok",
        }


def test_not_ready_without_the_raw_topic(
    media: FakeMedia, tracer_provider: TracerProvider
) -> None:
    kafka = FakeKafka(topics={})
    with client(kafka, media, tracer_provider, max_events=1) as c:
        response = c.get("/readyz")
        assert response.status_code == 503
        assert response.json()["checks"]["kafka"] == "failed"


def test_not_ready_when_bucket_is_unreachable(
    kafka: FakeKafka, media: FakeMedia, tracer_provider: TracerProvider
) -> None:
    media.is_ready = False
    with client(kafka, media, tracer_provider, max_events=1) as c:
        assert c.get("/readyz").json()["checks"]["object_storage"] == "failed"


def test_pipeline_runs_in_background_and_status_reports_counters(
    kafka: FakeKafka, media: FakeMedia, tracer_provider: TracerProvider
) -> None:
    with client(
        kafka, media, tracer_provider, max_events=6, image_ratio=0.5, seed=11
    ) as c:
        wait_until(lambda: c.get("/status").json().get("completed"))
        status = c.get("/status").json()

    assert status["state"] == "running"
    assert status["attempted"] == 6
    assert status["published"]["text"] + status["published"]["image"] == 6
    assert status["published"]["image"] == len(media.objects) > 0
    for message in kafka.on("content.raw"):
        parse(ContentEvent, message["value"])
    assert kafka.started is False  # stopped on shutdown


def test_build_sources_follows_settings(tmp_path: Path) -> None:
    import random

    rng = random.Random(0)
    text, image = build_sources(make_settings(), rng)
    assert isinstance(text, SyntheticTextSource)
    assert isinstance(image, SyntheticImageSource)

    csv_path = tmp_path / "train.csv"
    text, image = build_sources(
        make_settings(
            text_source="jigsaw",
            jigsaw_csv=csv_path,
            image_source="directory",
            image_dir=tmp_path,
        ),
        rng,
    )
    assert isinstance(text, JigsawCsvSource)
    assert isinstance(image, ImageDirectorySource)

    _, image = build_sources(make_settings(image_source="disabled"), rng)
    assert image is None
