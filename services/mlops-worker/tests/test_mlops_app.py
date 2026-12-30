# services/mlops-worker/tests/test_mlops_app.py
import logging
import time
from collections.abc import Iterator
from typing import Any
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider

from mlops_worker.app import Stores, create_app
from mlops_worker.config import AppSettings, MlopsSettings
from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_common.schemas import GroundTruth, utcnow
from safestream_common.testing import (
    FakeConsumerBackend,
    FakeProducerBackend,
    record,
    record_of,
)
from safestream_db.settings import DatabaseSettings

TOPICS = TopicSettings()


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    logging.getLogger().handlers = []


class FakeStores:
    def __init__(self) -> None:
        self.saved: list[GroundTruth] = []
        self.purges = 0
        self.checks = 0

    async def save(self, event: GroundTruth) -> bool:
        self.saved.append(event)
        return True

    async def purge(self) -> tuple[int, int]:
        self.purges += 1
        return 3, 1

    async def served_since(self, since: Any) -> list[Any]:
        self.checks += 1
        raise ConnectionError("database restarting")

    async def current_policy(self) -> None:
        return None

    async def ping(self) -> bool:
        return True

    async def close(self) -> None:
        return None


def settings() -> AppSettings:
    return AppSettings(
        service=ServiceSettings(service_name="mlops-worker"),
        kafka=KafkaSettings(bootstrap_servers="unused:9092", client_id="m"),
        consumer=ConsumerSettings(group_id="mlops-worker", retry_attempts=1),
        database=DatabaseSettings(
            host="unused",
            port=5432,
            db="x",
            user="x",
            password="x",  # type: ignore[arg-type]
        ),
        topics=TOPICS,
        mlops=MlopsSettings(
            http_port=8080, interval_s=0.02, retention_interval_s=0.02
        ),
    )


def test_labels_are_stored_and_a_failing_job_does_not_stop_the_other() -> None:
    truth = GroundTruth(
        event_id=uuid4(),
        content_id=uuid4(),
        source="jigsaw",
        taxonomy="jigsaw_toxic_comment",
        labels={"toxic": 1},
        occurred_at=utcnow(),
    )
    fake = FakeStores()
    producer = FakeProducerBackend()
    topic = TOPICS.ground_truth
    consumer = FakeConsumerBackend(
        batches=[[record_of(truth, topic=topic), record(b"{", topic=topic)]]
    )
    app = create_app(
        settings(),
        producer_backend=producer,  # type: ignore[arg-type]
        consumer_backend=consumer,
        stores=Stores(
            truth=fake,
            monitor=fake,  # type: ignore[arg-type]
            purge=fake.purge,
            ping=fake.ping,
            close=fake.close,
        ),
        tracer_provider=TracerProvider(),
    )
    with TestClient(app) as client:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not (
            consumer.commits and fake.purges > 2 and fake.checks > 2
        ):
            time.sleep(0.02)
        assert client.get("/readyz").status_code == 200
        status = client.get("/status").json()

    assert fake.saved == [truth]
    # The undecodable record went to the DLQ, the only topic ever written.
    assert {m["topic"] for m in producer.sent} == {TOPICS.dlq}
    assert status["job_failures"]["monitor"] > 1
    assert "retention" not in status["job_failures"]
    assert status["retention"]["content_deleted"] == 3
    assert status["retention"]["reviews_anonymised"] == 1
