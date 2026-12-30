# shared/python/safestream_common/kafka.py
"""Contract-enforcing Kafka producer (ADR-0001, ADR-0011).

`ContractProducer.publish()` is the only way services put events on Kafka:

* the document is validated against its JSON Schema first, so invalid events
  never reach the broker;
* the message key is `content_id`, so all events about one item land on one
  partition, in order;
* headers carry `schema`, `schema_version`, `idempotency_key` and the W3C trace
  context of a PRODUCER span.

The Kafka client sits behind a small protocol so the logic is unit-tested
without a broker. The consumer side lives in `safestream_common.consumer`.
"""

from __future__ import annotations

import ssl
from typing import Any, Protocol, Self

from aiokafka import AIOKafkaProducer
from opentelemetry import trace
from opentelemetry.trace import SpanKind, Tracer

from safestream_common import metrics
from safestream_common.config import KafkaSettings
from safestream_common.schemas import Contract, validate_document
from safestream_common.tracing import KafkaHeaders, inject_kafka_headers

HEADER_SCHEMA = "schema"
HEADER_SCHEMA_VERSION = "schema_version"
HEADER_IDEMPOTENCY_KEY = "idempotency_key"


class ProducerBackend(Protocol):
    """The subset of `AIOKafkaProducer` this module relies on."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def send_and_wait(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        partition: int | None = None,
        timestamp_ms: int | None = None,
        headers: KafkaHeaders | None = None,
    ) -> Any: ...

    async def partitions_for(self, topic: str) -> set[int]: ...


def message_key(event: Contract) -> bytes | None:
    """Partition key: the event's `content_id`, when it has one."""
    content_id = getattr(event, "content_id", None)
    return str(content_id).encode("ascii") if content_id is not None else None


def contract_headers(event: Contract) -> KafkaHeaders:
    """Contract metadata headers (trace context is added at publish time)."""
    headers: KafkaHeaders = [
        (HEADER_SCHEMA, event.SCHEMA_NAME.encode("ascii")),
        (HEADER_SCHEMA_VERSION, event.schema_version.encode("ascii")),
    ]
    idempotency_key = getattr(event, "idempotency_key", None)
    if idempotency_key is not None:
        headers.append(
            (HEADER_IDEMPOTENCY_KEY, str(idempotency_key).encode("ascii"))
        )
    return headers


class ContractProducer:
    """Publishes contract events with validation, keys, headers and tracing."""

    def __init__(
        self, backend: ProducerBackend, *, tracer: Tracer | None = None
    ):
        self._backend = backend
        self._tracer = tracer or trace.get_tracer(__name__)
        self._started = False

    @property
    def started(self) -> bool:
        return self._started

    async def start(self) -> None:
        await self._backend.start()
        self._started = True

    async def stop(self) -> None:
        if self._started:
            await self._backend.stop()
            self._started = False

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.stop()

    async def topic_ready(self, topic: str) -> bool:
        """Readiness probe: started, broker reachable and `topic` exists.

        Fetches metadata, so it fails when the broker is down or the topic
        was never created (auto-creation is disabled by design).
        """
        if not self._started:
            return False
        partitions = await self._backend.partitions_for(topic)
        return bool(partitions)

    async def publish(self, topic: str, event: Contract) -> None:
        """Validate and publish `event` to `topic`.

        Raises `ContractViolation` without sending anything if the event does
        not satisfy its schema.
        """
        payload = event.to_json_bytes()
        validate_document(event.SCHEMA_NAME, event.to_document())
        key = message_key(event)

        with self._tracer.start_as_current_span(
            f"{topic} publish",
            kind=SpanKind.PRODUCER,
            attributes={
                "messaging.system": "kafka",
                "messaging.operation.type": "publish",
                "messaging.destination.name": topic,
                "messaging.kafka.message.key": key.decode("ascii")
                if key
                else "",
                "safestream.schema": event.SCHEMA_NAME,
            },
        ):
            headers = inject_kafka_headers(contract_headers(event))
            await self._backend.send_and_wait(
                topic, value=payload, key=key, headers=headers
            )
        metrics.published(topic)


def security_options(settings: KafkaSettings) -> dict[str, Any]:
    """aiokafka keyword arguments for SASL, empty for other protocols."""
    options: dict[str, Any] = {"security_protocol": settings.security_protocol}
    if settings.security_protocol.startswith("SASL_"):
        assert settings.sasl_password is not None  # enforced by KafkaSettings
        options |= {
            "sasl_mechanism": settings.sasl_mechanism,
            "sasl_plain_username": settings.sasl_username,
            "sasl_plain_password": settings.sasl_password.get_secret_value(),
        }
    if settings.security_protocol.endswith("SSL"):
        # aiokafka refuses TLS without an explicit context.
        options["ssl_context"] = ssl.create_default_context(
            cafile=str(settings.ssl_cafile) if settings.ssl_cafile else None
        )
    return options


def create_kafka_producer(settings: KafkaSettings) -> AIOKafkaProducer:
    """An idempotent, acks=all producer configured from the environment."""
    return AIOKafkaProducer(
        bootstrap_servers=settings.bootstrap_servers,
        client_id=settings.client_id,
        request_timeout_ms=settings.request_timeout_ms,
        acks="all",
        enable_idempotence=True,
        linger_ms=5,
        **security_options(settings),
    )
