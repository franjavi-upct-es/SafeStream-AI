# shared/python/safestream_common/consumer.py
"""Contract-validating Kafka consumer with retries and a DLQ (rule 6, ADR-0014).

Every SafeStream consumer is a `ContractConsumer`. For each record it:

1. continues the producer's trace (CONSUMER span from the `traceparent` header);
2. decodes the value and validates it against the JSON Schema *and* the
   Pydantic model; anything undecodable goes to the DLQ at once;
3. calls the handler, retrying transient failures with backoff;
4. dead-letters the record when the handler raises `PermanentError` or the
   retries are exhausted, keeping the original bytes and headers;
5. commits a partition's offset only after every record before it was handled
   or dead-lettered.

Records of one partition are handled in order. Those of different partitions
may be handled at the same time, up to `concurrency` partitions (ADR-0024):
the key is the content id, so everything about one item stays in order within
a topic.

Delivery is therefore at-least-once: a crash before the commit replays the
records, so handlers must be idempotent (they deduplicate on `idempotency_key`).
If the DLQ itself cannot be written, the loop stops without committing rather
than drop a message.
"""

import asyncio
import json
import re
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Mapping, Set
from dataclasses import dataclass, field
from typing import Any, Protocol
from uuid import UUID

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition
from aiokafka.errors import CommitFailedError, KafkaError
from opentelemetry import trace
from opentelemetry.trace import SpanKind, Status, StatusCode, Tracer
from pydantic import ValidationError

from safestream_common import metrics
from safestream_common.config import ConsumerSettings, KafkaSettings
from safestream_common.kafka import (
    HEADER_SCHEMA,
    ContractProducer,
    security_options,
)
from safestream_common.logging import get_logger
from safestream_common.retry import RetryError, RetryPolicy, retry_async
from safestream_common.schemas import (
    Contract,
    ContractViolation,
    DlqEnvelope,
    validate_document,
)
from safestream_common.tracing import extract_kafka_context

_log = get_logger(__name__)

_ERROR_TYPE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
# How long to wait for new records while some partitions are still at work.
BUSY_POLL_MS = 50
DLQ_PUBLISH_POLICY = RetryPolicy(attempts=8, base_delay_s=0.5, max_delay_s=10.0)
KAFKA_TRANSIENT: tuple[type[BaseException], ...] = (
    KafkaError,
    OSError,
    TimeoutError,
)

type Record = ConsumerRecord[bytes, bytes]


class PermanentError(Exception):
    """A failure that retrying cannot fix; the record goes straight to the DLQ.

    `error_type` becomes `dlq_envelope.error.type` (snake_case).
    """

    def __init__(self, error_type: str, message: str) -> None:
        if not _ERROR_TYPE.match(error_type):
            raise ValueError(f"error_type must be snake_case: {error_type!r}")
        self.error_type = error_type
        super().__init__(message)


class _Undecodable(Exception):
    def __init__(
        self, error_type: str, message: str, content_id: UUID | None
    ) -> None:
        self.error_type = error_type
        self.content_id = content_id
        super().__init__(message)


class ConsumerBackend(Protocol):
    """The subset of `AIOKafkaConsumer` this module relies on."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def getmany(
        self,
        *partitions: TopicPartition,
        timeout_ms: int = 0,
        max_records: int | None = None,
    ) -> Mapping[TopicPartition, list[Record]]: ...

    def assignment(self) -> Set[TopicPartition]: ...

    async def commit(self, offsets: dict[TopicPartition, int]) -> None: ...


Handler = Callable[[Any, Record], Awaitable[None]]


@dataclass
class ConsumerStats:
    received: int = 0
    handled: int = 0
    dead_lettered: Counter[str] = field(default_factory=Counter)
    commits: int = 0
    last_error: str | None = None
    last_poll_at: float | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "received": self.received,
            "handled": self.handled,
            "dead_lettered": dict(self.dead_lettered),
            "commits": self.commits,
            "last_error": self.last_error,
        }


def _headers(record: Record) -> dict[str, str]:
    out: dict[str, str] = {}
    for key, value in record.headers or ():
        if value is None:
            continue
        try:
            out[key] = value.decode("utf-8")
        except UnicodeDecodeError:
            continue
    return out


def _content_id_of(document: Any) -> UUID | None:
    if not isinstance(document, dict):
        return None
    try:
        return UUID(str(document.get("content_id")))
    except ValueError:
        return None


class ContractConsumer[C: Contract]:
    def __init__(
        self,
        backend: ConsumerBackend,
        *,
        model: type[C] | Mapping[str, type[Contract]],
        handler: Callable[[C, Record], Awaitable[None]],
        dlq_producer: ContractProducer,
        dlq_topic: str,
        service: str,
        group_id: str,
        retry_policy: RetryPolicy,
        retry_on: tuple[type[BaseException], ...] = (Exception,),
        poll_timeout_ms: int = 1_000,
        max_records: int = 50,
        concurrency: int = 1,
        stall_after_s: float = 60.0,
        tracer: Tracer | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
        dlq_policy: RetryPolicy = DLQ_PUBLISH_POLICY,
    ) -> None:
        self._backend = backend
        # One contract for every subscribed topic, or one per topic (a consumer
        # that joins several result streams, e.g. the decision engine).
        self._models: Mapping[str, type[Contract]] | None = (
            None if isinstance(model, type) else dict(model)
        )
        self._model: type[Contract] | None = (
            model if isinstance(model, type) else None
        )
        self._handler = handler
        self._dlq = dlq_producer
        self._dlq_topic = dlq_topic
        self._service = service
        self._group_id = group_id
        self._retry_policy = retry_policy
        self._retry_on = retry_on
        self._poll_timeout_ms = poll_timeout_ms
        self._max_records = max_records
        self._concurrency = concurrency
        # When each partition at work last started a record.
        self._working: dict[TopicPartition, float] = {}
        self._stall_after_s = stall_after_s
        self._tracer = tracer or trace.get_tracer(__name__)
        self._sleep = sleep
        self._clock = clock
        self._dlq_policy = dlq_policy
        self._started = False
        self.stats = ConsumerStats()

    # -- lifecycle -----------------------------------------------------------

    async def start(self) -> None:
        await self._backend.start()
        self._started = True

    async def stop(self) -> None:
        if self._started:
            await self._backend.stop()
            self._started = False

    def ready(self) -> bool:
        """Started, polling, and no record stuck in its handler."""
        last = self.stats.last_poll_at
        if not self._started or last is None:
            return False
        oldest = min([last, *self._working.values()])
        return self._clock() - oldest < self._stall_after_s

    async def run(self, stop: asyncio.Event) -> None:
        """Poll until `stop`, then finish the records in hand and return.

        Every partition that delivers records gets a task, and at most
        `concurrency` of them work at once. Only partitions without a task are
        polled, so records of one partition never run side by side, and a slow
        record holds up its own partition but not the others.
        """
        _log.info("consumer_started", group_id=self._group_id)
        slots = asyncio.Semaphore(self._concurrency)
        busy: dict[TopicPartition, asyncio.Task[None]] = {}
        try:
            while not stop.is_set():
                idle = self._backend.assignment() - busy.keys()
                if busy and not idle:
                    await asyncio.wait(
                        busy.values(),
                        timeout=self._poll_timeout_ms / 1000,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                else:
                    # A partition that finishes meanwhile is polled again only
                    # after this call, hence the short timeout.
                    batch = await self._backend.getmany(
                        *idle,
                        timeout_ms=(
                            min(BUSY_POLL_MS, self._poll_timeout_ms)
                            if busy
                            else self._poll_timeout_ms
                        ),
                        max_records=self._max_records,
                    )
                    for partition, records in batch.items():
                        if records:
                            self._working[partition] = self._clock()
                            busy[partition] = asyncio.create_task(
                                self._work(partition, records, slots, stop)
                            )
                self.stats.last_poll_at = self._clock()
                self._reap(busy)
            if busy:
                await asyncio.wait(busy.values())
                self._reap(busy)
        finally:
            # Reached with tasks left only when one of them failed (a DLQ
            # outage) or the loop was cancelled: what they have not committed
            # is replayed.
            for task in busy.values():
                task.cancel()
            await asyncio.gather(*busy.values(), return_exceptions=True)
            self._working.clear()
        _log.info("consumer_stopped", **self.stats.as_dict())

    def _reap(self, busy: dict[TopicPartition, asyncio.Task[None]]) -> None:
        """Forget finished partitions; raise what one of them raised."""
        for partition in [p for p, task in busy.items() if task.done()]:
            task = busy.pop(partition)
            self._working.pop(partition, None)
            task.result()

    async def _work(
        self,
        partition: TopicPartition,
        records: list[Record],
        slots: asyncio.Semaphore,
        stop: asyncio.Event,
    ) -> None:
        """Handle one partition's records in order, then commit them."""
        async with slots:
            done: Record | None = None
            for record in records:
                self._working[partition] = self._clock()
                await self.process(record)
                done = record
                if stop.is_set():
                    break  # shutting down: commit what is done, leave the rest
            assert done is not None
            self._report_lag(partition, done)
            await self._commit(partition, done.offset + 1)

    def _report_lag(self, partition: TopicPartition, last: Record) -> None:
        """Records still waiting on a partition after `last`.

        The broker returns the high-water mark with every fetch, so this
        costs no extra request. A partition that is caught up last reported a
        lag of 0.
        """
        highwater = getattr(self._backend, "highwater", None)
        if highwater is None:
            return
        try:
            end = highwater(partition)
        except Exception:  # partition revoked meanwhile
            return
        if end is not None:
            metrics.consumer_lag(
                partition.topic,
                partition.partition,
                self._group_id,
                max(end - last.offset - 1, 0),
            )

    async def _commit(self, partition: TopicPartition, offset: int) -> None:
        try:
            await self._backend.commit({partition: offset})
            self.stats.commits += 1
        except (CommitFailedError, KafkaError) as exc:
            # A rebalance took the partition away; the new owner replays
            # from the last commit and idempotent handlers absorb it.
            _log.warning("commit_failed", error=f"{type(exc).__name__}: {exc}")

    # -- one record ----------------------------------------------------------

    def _model_for(self, record: Record) -> type[Contract]:
        if self._model is not None:
            return self._model
        assert self._models is not None
        try:
            return self._models[record.topic]
        except KeyError:
            raise _Undecodable(
                "unexpected_topic",
                f"no contract configured for {record.topic!r}",
                None,
            ) from None

    def _decode(self, record: Record) -> C:
        model = self._model_for(record)
        headers = _headers(record)
        expected = model.SCHEMA_NAME
        if headers.get(HEADER_SCHEMA, expected) != expected:
            raise _Undecodable(
                "unexpected_schema",
                f"header schema={headers[HEADER_SCHEMA]!r}, expected {expected!r}",
                None,
            )
        if record.value is None:
            raise _Undecodable("deserialization", "record has no value", None)
        try:
            document = json.loads(record.value)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise _Undecodable("deserialization", str(exc), None) from exc
        content_id = _content_id_of(document)
        try:
            validate_document(expected, document)
            decoded: C = model.model_validate_json(record.value)  # type: ignore[assignment]
            return decoded
        except (ContractViolation, ValidationError) as exc:
            raise _Undecodable(
                "schema_validation", str(exc), content_id
            ) from exc

    async def process(self, record: Record) -> None:
        self.stats.received += 1
        started = time.perf_counter()
        handled = await self._process(record)
        metrics.consumed(
            record.topic,
            self._group_id,
            "handled" if handled else "dead_lettered",
            time.perf_counter() - started,
        )

    async def _process(self, record: Record) -> bool:
        """Handle or dead-letter one record; True when it was handled."""
        with self._tracer.start_as_current_span(
            f"{record.topic} process",
            context=extract_kafka_context(record.headers),
            kind=SpanKind.CONSUMER,
            attributes={
                "messaging.system": "kafka",
                "messaging.operation.type": "process",
                "messaging.destination.name": record.topic,
                "messaging.destination.partition.id": str(record.partition),
                "messaging.kafka.offset": record.offset,
                "messaging.consumer.group.name": self._group_id,
            },
        ) as span:
            try:
                event = self._decode(record)
            except _Undecodable as exc:
                span.set_status(Status(StatusCode.ERROR, exc.error_type))
                await self._dead_letter(
                    record, exc.error_type, str(exc), 1, exc.content_id
                )
                return False

            span.set_attribute(
                "safestream.content_id", str(getattr(event, "content_id", ""))
            )
            try:
                await retry_async(
                    f"handle {record.topic}",
                    lambda: self._handler(event, record),
                    policy=self._retry_policy,
                    retry_on=self._retry_on,
                    give_up_on=(PermanentError,),
                    sleep=self._sleep,
                )
            except PermanentError as exc:
                span.set_status(Status(StatusCode.ERROR, exc.error_type))
                await self._dead_letter(
                    record,
                    exc.error_type,
                    str(exc),
                    1,
                    getattr(event, "content_id", None),
                )
                return False
            except RetryError as exc:
                cause = exc.__cause__
                message = (
                    f"{type(cause).__name__}: {cause}" if cause else str(exc)
                )
                span.set_status(Status(StatusCode.ERROR, "retries_exhausted"))
                await self._dead_letter(
                    record,
                    "retries_exhausted",
                    message,
                    exc.attempts,
                    getattr(event, "content_id", None),
                )
                return False
            self.stats.handled += 1
            return True

    async def _dead_letter(
        self,
        record: Record,
        error_type: str,
        message: str,
        attempts: int,
        content_id: UUID | None,
    ) -> None:
        envelope = DlqEnvelope.from_failed_record(
            service=self._service,
            consumer_group=self._group_id,
            topic=record.topic,
            partition=record.partition,
            offset=record.offset,
            key=record.key,
            value=record.value or b"",
            headers=list(record.headers or ()),
            error_type=error_type,
            error_message=message,
            attempts=attempts,
            content_id=content_id,
        )
        # Never swallow a DLQ failure: raising here stops the loop before the
        # commit, so the record is replayed instead of lost.
        await retry_async(
            f"publish {self._dlq_topic}",
            lambda: self._dlq.publish(self._dlq_topic, envelope),
            policy=self._dlq_policy,
            retry_on=KAFKA_TRANSIENT,
            sleep=self._sleep,
        )
        self.stats.dead_lettered[error_type] += 1
        metrics.dead_lettered(record.topic, error_type)
        self.stats.last_error = error_type
        # Validation messages quote the rejected value, which can be somebody's
        # text. The envelope keeps them; logs only say where to look.
        quotes_input = error_type in ("deserialization", "schema_validation")
        _log.warning(
            "message_dead_lettered",
            error_type=error_type,
            error=(f"see {self._dlq_topic}" if quotes_input else message[:500]),
            attempts=attempts,
            topic=record.topic,
            partition=record.partition,
            offset=record.offset,
            content_id=str(content_id) if content_id else None,
        )


def create_kafka_consumer(
    kafka: KafkaSettings, consumer: ConsumerSettings, topics: Iterable[str]
) -> AIOKafkaConsumer:
    """A manually-committing consumer configured from the environment."""
    return AIOKafkaConsumer(
        *topics,
        bootstrap_servers=kafka.bootstrap_servers,
        client_id=kafka.client_id,
        request_timeout_ms=kafka.request_timeout_ms,
        group_id=consumer.group_id,
        enable_auto_commit=False,
        auto_offset_reset=consumer.auto_offset_reset,
        max_poll_records=consumer.max_poll_records,
        max_poll_interval_ms=consumer.max_poll_interval_ms,
        session_timeout_ms=consumer.session_timeout_ms,
        heartbeat_interval_ms=consumer.heartbeat_interval_ms,
        **security_options(kafka),
    )
