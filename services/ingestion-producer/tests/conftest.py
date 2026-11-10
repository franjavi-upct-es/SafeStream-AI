# services/ingestion-producer/tests/conftest.py
"""Fixtures for the ingestion-producer unit tests."""

import os
from collections.abc import Iterator

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from producer_fakes import FakeKafka, FakeMedia

from ingestion_producer.config import AppSettings, ProducerSettings
from safestream_common.config import (
    KafkaSettings,
    ObjectStorageSettings,
    ServiceSettings,
    TopicSettings,
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith(
            ("PRODUCER_", "KAFKA_", "S3_", "TOPIC_", "OTEL_", "SERVICE_")
        ):
            monkeypatch.delenv(name, raising=False)


@pytest.fixture
def span_exporter() -> InMemorySpanExporter:
    return InMemorySpanExporter()


@pytest.fixture
def tracer_provider(
    span_exporter: InMemorySpanExporter,
) -> Iterator[TracerProvider]:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(span_exporter))
    yield provider
    provider.shutdown()


@pytest.fixture
def kafka() -> FakeKafka:
    return FakeKafka(topics={"content.raw": {0, 1, 2}})


@pytest.fixture
def media() -> FakeMedia:
    return FakeMedia()


def make_settings(**producer: object) -> AppSettings:
    base: dict[str, object] = {
        "http_port": 8080,
        "events_per_second": 1000,
        "seed": 7,
    }
    return AppSettings(
        service=ServiceSettings(service_name="ingestion-producer"),
        kafka=KafkaSettings(bootstrap_servers="unused:9092", client_id="test"),
        storage=ObjectStorageSettings(
            region="us-east-1",
            access_key_id="test",  # type: ignore[arg-type]
            secret_access_key="test",  # type: ignore[arg-type]
        ),
        topics=TopicSettings(),
        producer=ProducerSettings(**{**base, **producer}),  # type: ignore[arg-type]
    )
