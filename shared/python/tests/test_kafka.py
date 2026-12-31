# shared/python/tests/test_kafka.py
"""ContractProducer: validation, keys, headers and tracing, without a broker."""

from dataclasses import dataclass, field
from typing import Any

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from opentelemetry.trace import SpanKind

from safestream_common.config import KafkaSettings
from safestream_common.kafka import (
    ContractProducer,
    contract_headers,
    create_kafka_producer,
    message_key,
)
from safestream_common.schemas import (
    ContentEvent,
    ContentPayload,
    ContractViolation,
    DlqEnvelope,
)
from safestream_common.testing import FakeProducerBackend


@dataclass
class FakeBackend:
    sent: list[dict[str, Any]] = field(default_factory=list)
    started: bool = False
    stopped: bool = False
    topics: dict[str, set[int]] = field(default_factory=dict)

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def send_and_wait(self, topic: str, **kwargs: Any) -> None:
        self.sent.append({"topic": topic, **kwargs})

    async def partitions_for(self, topic: str) -> set[int]:
        return self.topics.get(topic, set())


@pytest.fixture
def backend() -> FakeBackend:
    return FakeBackend()


@pytest.fixture
def producer(
    backend: FakeBackend, tracer_provider: TracerProvider
) -> ContractProducer:
    return ContractProducer(backend, tracer=tracer_provider.get_tracer("test"))


async def test_publish_sends_validated_payload_with_key_and_headers(
    producer: ContractProducer, backend: FakeBackend
) -> None:
    event = ContentEvent.new_text("hello", source="api")

    await producer.publish("content.raw", event)

    [msg] = backend.sent
    assert msg["topic"] == "content.raw"
    assert msg["key"] == str(event.content_id).encode()
    assert ContentEvent.model_validate_json(msg["value"]) == event
    headers = dict(msg["headers"])
    assert headers["schema"] == b"content_event"
    assert headers["schema_version"] == b"1.0"
    assert headers["idempotency_key"] == event.idempotency_key.encode()
    assert "traceparent" in headers


async def test_invalid_event_is_never_sent(
    producer: ContractProducer, backend: FakeBackend
) -> None:
    valid = ContentEvent.new_text("hello", source="api")
    # model_construct bypasses Pydantic, simulating a bug upstream.
    broken = ContentEvent.model_construct(
        **{**dict(valid), "payload": ContentPayload.model_construct(text="")}
    )

    with pytest.raises(ContractViolation):
        await producer.publish("content.raw", broken)
    assert backend.sent == []


async def test_publish_creates_a_producer_span_linked_to_the_header(
    producer: ContractProducer,
    backend: FakeBackend,
    span_exporter: InMemorySpanExporter,
) -> None:
    await producer.publish(
        "content.raw", ContentEvent.new_text("x", source="api")
    )

    [span] = span_exporter.get_finished_spans()
    assert span.name == "content.raw publish"
    assert span.kind is SpanKind.PRODUCER
    assert span.attributes is not None
    assert span.attributes["messaging.destination.name"] == "content.raw"
    traceparent = dict(backend.sent[0]["headers"])["traceparent"].decode()
    assert traceparent.split("-")[1] == format(span.context.trace_id, "032x")
    assert traceparent.split("-")[2] == format(span.context.span_id, "016x")


async def test_context_manager_starts_and_stops_backend(
    producer: ContractProducer, backend: FakeBackend
) -> None:
    async with producer:
        assert backend.started and producer.started
    assert backend.stopped and not producer.started


async def test_stop_without_start_is_a_no_op(
    producer: ContractProducer, backend: FakeBackend
) -> None:
    await producer.stop()
    assert backend.stopped is False


def test_message_key_is_none_without_content_id() -> None:
    envelope = DlqEnvelope.from_failed_record(
        service="s",
        consumer_group="g",
        topic="t",
        partition=0,
        offset=0,
        key=None,
        value=b"",
        headers=[],
        error_type="deserialization",
        error_message="",
        attempts=1,
    )
    assert message_key(envelope) is None
    assert "idempotency_key" not in dict(contract_headers(envelope))


def test_create_kafka_producer_is_idempotent_and_acks_all(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}
    monkeypatch.setattr(
        "safestream_common.kafka.AIOKafkaProducer",
        lambda **kwargs: captured.update(kwargs),
    )
    create_kafka_producer(
        KafkaSettings(bootstrap_servers="redpanda:9092", client_id="unit")
    )
    assert captured["bootstrap_servers"] == "redpanda:9092"
    assert captured["acks"] == "all"
    assert captured["enable_idempotence"] is True
    assert "sasl_mechanism" not in captured


def test_create_kafka_producer_passes_sasl_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}
    monkeypatch.setattr(
        "safestream_common.kafka.AIOKafkaProducer",
        lambda **kwargs: captured.update(kwargs),
    )
    create_kafka_producer(
        KafkaSettings(
            bootstrap_servers="broker:9093",
            client_id="unit",
            security_protocol="SASL_SSL",
            sasl_mechanism="SCRAM-SHA-512",
            sasl_username="svc",
            sasl_password="s3cret",  # type: ignore[arg-type]
        )
    )
    assert captured["sasl_plain_password"] == "s3cret"
    assert captured["sasl_mechanism"] == "SCRAM-SHA-512"


async def test_topic_ready_requires_start_and_existing_topic(
    producer: ContractProducer, backend: FakeBackend
) -> None:
    backend.topics["content.raw"] = {0, 1, 2}

    assert await producer.topic_ready("content.raw") is False  # not started
    await producer.start()
    assert await producer.topic_ready("content.raw") is True
    assert await producer.topic_ready("content.missing") is False


async def test_a_lost_broker_is_noticed_and_does_not_hang_callers() -> None:
    backend = FakeProducerBackend()
    producer = ContractProducer(backend)
    await producer.start()
    event = ContentEvent.new_text("hi", source="api")
    assert await producer.broker_reachable()
    assert await producer.topic_ready("content.raw")

    backend.down = True
    assert not await producer.broker_reachable()
    assert not await producer.topic_ready("content.raw")
    with pytest.raises(TimeoutError):
        await producer.publish("content.raw", event, timeout_s=0.01)

    backend.down = False
    await producer.publish("content.raw", event, timeout_s=1)
    assert len(backend.sent) == 1
