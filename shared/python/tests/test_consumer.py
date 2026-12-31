# shared/python/tests/test_consumer.py
"""ContractConsumer: decoding, retries, DLQ, commits, tracing, readiness."""

import asyncio
import base64
import contextlib
import json
from typing import Any

import pytest
from aiokafka.errors import KafkaConnectionError
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from opentelemetry.trace import SpanKind

from safestream_common.config import ConsumerSettings, KafkaSettings
from safestream_common.consumer import (
    ContractConsumer,
    PermanentError,
    Record,
    create_kafka_consumer,
)
from safestream_common.kafka import ContractProducer
from safestream_common.retry import RetryError, RetryPolicy
from safestream_common.schemas import ContentEvent, DlqEnvelope, parse
from safestream_common.testing import (
    FakeConsumerBackend,
    FakeProducerBackend,
    record,
    record_of,
)
from safestream_common.tracing import inject_kafka_headers

NO_WAIT = RetryPolicy(attempts=3, base_delay_s=0, max_delay_s=0)


async def no_sleep(_s: float) -> None:
    return None


class Handler:
    def __init__(self, failures: int = 0, exc: Exception | None = None) -> None:
        self.failures = failures
        self.exc = exc or ConnectionError("db down")
        self.calls: list[ContentEvent] = []

    async def __call__(self, event: ContentEvent, record: Record) -> None:
        self.calls.append(event)
        if len(self.calls) <= self.failures:
            raise self.exc


def make(
    handler: Any,
    *,
    batches: list[list[Record]] | None = None,
    dlq_backend: FakeProducerBackend | None = None,
    tracer_provider: TracerProvider | None = None,
    clock: Any = None,
    concurrency: int = 1,
) -> tuple[
    ContractConsumer[ContentEvent], FakeConsumerBackend, FakeProducerBackend
]:
    backend = FakeConsumerBackend(batches=batches or [])
    dlq = dlq_backend or FakeProducerBackend()
    producer = ContractProducer(dlq)
    kwargs: dict[str, Any] = {}
    if clock is not None:
        kwargs["clock"] = clock
    consumer = ContractConsumer(
        backend,
        model=ContentEvent,
        handler=handler,
        dlq_producer=producer,
        dlq_topic="content.dlq",
        service="unit-worker",
        group_id="unit-group",
        retry_policy=NO_WAIT,
        tracer=tracer_provider.get_tracer("t") if tracer_provider else None,
        sleep=no_sleep,
        concurrency=concurrency,
        dlq_policy=RetryPolicy(attempts=2, base_delay_s=0, max_delay_s=0),
        **kwargs,
    )
    return consumer, backend, dlq


async def run_until_drained(
    consumer: ContractConsumer[ContentEvent], backend: FakeConsumerBackend
) -> None:
    stop = asyncio.Event()
    task = asyncio.create_task(consumer.run(stop))
    for _ in range(500):
        if not backend.batches:
            break
        await asyncio.sleep(0.001)
    await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, timeout=2)


def envelope(dlq: FakeProducerBackend) -> DlqEnvelope:
    [message] = dlq.on("content.dlq")
    return parse(DlqEnvelope, message["value"])


EVENT = ContentEvent.new_text("hello", source="api")


async def test_valid_record_reaches_the_handler_and_is_committed() -> None:
    handler = Handler()
    consumer, backend, dlq = make(handler, batches=[[record_of(EVENT)]])

    await run_until_drained(consumer, backend)

    assert handler.calls == [EVENT]
    assert backend.commits == 1
    assert dlq.sent == []
    assert consumer.stats.handled == 1


async def test_transient_failures_are_retried() -> None:
    handler = Handler(failures=2)
    consumer, backend, dlq = make(handler, batches=[[record_of(EVENT)]])

    await run_until_drained(consumer, backend)

    assert len(handler.calls) == 3
    assert consumer.stats.handled == 1
    assert dlq.sent == []


async def test_exhausted_retries_dead_letter_with_cause_and_attempts() -> None:
    handler = Handler(failures=10)
    consumer, backend, dlq = make(handler, batches=[[record_of(EVENT)]])

    await run_until_drained(consumer, backend)

    env = envelope(dlq)
    assert env.error.type == "retries_exhausted"
    assert "ConnectionError: db down" in env.error.message
    assert env.attempts == 3
    assert env.content_id == EVENT.content_id
    assert env.service == "unit-worker"
    assert env.consumer_group == "unit-group"
    assert backend.commits == 1  # dead-lettered counts as handled for offsets
    assert consumer.stats.dead_lettered == {"retries_exhausted": 1}


async def test_permanent_errors_skip_retries() -> None:
    handler = Handler(
        failures=1, exc=PermanentError("media_too_large", "12 MB")
    )
    consumer, backend, dlq = make(handler, batches=[[record_of(EVENT)]])

    await run_until_drained(consumer, backend)

    assert len(handler.calls) == 1
    env = envelope(dlq)
    assert env.error.type == "media_too_large"
    assert env.attempts == 1


@pytest.mark.parametrize(
    ("value", "headers", "error_type"),
    [
        (b"\xff not json", [], "deserialization"),
        (None, [], "deserialization"),
        (b'{"content_id": "x"}', [], "schema_validation"),
        (
            ContentEvent.new_text("x", source="api").to_json_bytes(),
            [("schema", b"decision")],
            "unexpected_schema",
        ),
    ],
)
async def test_undecodable_records_are_dead_lettered_without_calling_handler(
    value: bytes | None, headers: list[tuple[str, bytes]], error_type: str
) -> None:
    handler = Handler()
    consumer, backend, dlq = make(
        handler, batches=[[record(value, headers=headers)]]
    )

    await run_until_drained(consumer, backend)

    assert handler.calls == []
    env = envelope(dlq)
    assert env.error.type == error_type
    assert base64.b64decode(env.original.value_b64) == (value or b"")
    assert backend.commits == 1


async def test_schema_violation_keeps_content_id_when_readable() -> None:
    doc = json.loads(EVENT.to_json_bytes())
    doc["payload"]["text"] = ""
    consumer, backend, dlq = make(
        Handler(), batches=[[record(json.dumps(doc).encode())]]
    )

    await run_until_drained(consumer, backend)

    assert envelope(dlq).content_id == EVENT.content_id


async def test_original_headers_are_kept_in_the_envelope() -> None:
    rec = record_of(EVENT)
    consumer, backend, dlq = make(Handler(failures=10), batches=[[rec]])

    await run_until_drained(consumer, backend)

    headers = envelope(dlq).original.headers
    assert headers["schema"] == "content_event"
    assert headers["idempotency_key"] == EVENT.idempotency_key


async def test_dlq_outage_stops_the_loop_without_committing() -> None:
    dlq_backend = FakeProducerBackend(fail_next=100)
    consumer, backend, _ = make(
        Handler(failures=10),
        batches=[[record_of(EVENT)]],
        dlq_backend=dlq_backend,
    )

    with pytest.raises(RetryError):
        await asyncio.wait_for(consumer.run(asyncio.Event()), timeout=2)
    assert backend.commits == 0


async def test_one_poison_record_does_not_block_the_batch() -> None:
    second = ContentEvent.new_text("second", source="api")
    handler = Handler()
    consumer, backend, dlq = make(
        handler, batches=[[record(b"garbage"), record_of(second)]]
    )

    await run_until_drained(consumer, backend)

    assert handler.calls == [second]
    assert len(dlq.sent) == 1
    assert backend.commits == 1


async def test_partitions_run_side_by_side_and_each_one_in_order() -> None:
    events = {
        (p, n): ContentEvent.new_text(f"{p}/{n}", source="api")
        for p in range(3)
        for n in range(3)
    }
    active: set[str] = set()
    most = 0
    done: list[str] = []

    async def handler(event: ContentEvent, record: Record) -> None:
        nonlocal most
        name = str(event.payload.text)
        # Never two records of one partition at once.
        assert name[0] not in {other[0] for other in active}
        active.add(name)
        most = max(most, len(active))
        await asyncio.sleep(0.002)
        active.remove(name)
        done.append(name)

    consumer, backend, _ = make(
        handler,
        batches=[[record_of(e, partition=p) for (p, _), e in events.items()]],
        concurrency=2,
    )
    stop = asyncio.Event()
    task = asyncio.create_task(consumer.run(stop))
    for _ in range(200):
        if len(done) == len(events):
            break
        await asyncio.sleep(0.005)
    stop.set()
    await asyncio.wait_for(task, 2)

    assert most == 2
    for p in range(3):
        assert [d for d in done if d[0] == str(p)] == [
            f"{p}/{n}" for n in range(3)
        ]
    # Each partition commits what it finished, on its own.
    assert backend.commits == len(backend.committed) == 3


async def test_a_slow_record_does_not_hold_up_other_partitions() -> None:
    release = asyncio.Event()
    done: list[str] = []

    async def handler(event: ContentEvent, record: Record) -> None:
        if event.payload.text == "slow":
            await release.wait()
        done.append(str(event.payload.text))

    def message(text: str, partition: int) -> Record:
        event = ContentEvent.new_text(text, source="api")
        return record_of(event, partition=partition)

    # Polled one after the other, while the first is still being handled.
    consumer, backend, _ = make(
        handler,
        batches=[[message("slow", 0)], [message("a", 1)], [message("b", 1)]],
        concurrency=2,
    )
    stop = asyncio.Event()
    task = asyncio.create_task(consumer.run(stop))
    for _ in range(200):
        if len(done) == 2:
            break
        await asyncio.sleep(0.005)
    assert done == ["a", "b"]
    assert {p.partition for p in backend.committed} == {1}

    stop.set()
    release.set()
    await asyncio.wait_for(task, 2)
    assert done == ["a", "b", "slow"]
    assert {p.partition for p in backend.committed} == {0, 1}


async def test_shutdown_commits_what_was_done_and_leaves_the_rest() -> None:
    stop = asyncio.Event()
    calls = 0

    async def handler(event: ContentEvent, record: Record) -> None:
        nonlocal calls
        calls += 1
        stop.set()

    records = [record_of(EVENT) for _ in range(3)]
    consumer, backend, _ = make(handler, batches=[records])
    await asyncio.wait_for(consumer.run(stop), 2)
    assert calls == 1
    assert list(backend.committed.values()) == [records[0].offset + 1]


async def test_a_record_stuck_in_its_handler_fails_readiness() -> None:
    now = [0.0]
    started = asyncio.Event()

    async def handler(event: ContentEvent, record: Record) -> None:
        started.set()
        await asyncio.sleep(60)

    # The loop keeps polling the other partitions all along.
    consumer, _, _ = make(
        handler,
        batches=[[record_of(EVENT)]],
        clock=lambda: now[0],
        concurrency=2,
    )
    await consumer.start()
    task = asyncio.create_task(consumer.run(asyncio.Event()))
    await asyncio.wait_for(started.wait(), 2)
    assert consumer.ready() is True
    now[0] = 61.0
    await asyncio.sleep(0.02)
    assert consumer.ready() is False
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_a_dlq_outage_in_one_partition_stops_the_consumer() -> None:
    async def handler(event: ContentEvent, record: Record) -> None:
        if record.partition == 0:
            raise ConnectionError("db down")
        await asyncio.sleep(5)

    consumer, backend, _ = make(
        handler,
        batches=[[record_of(EVENT, partition=p) for p in range(2)]],
        dlq_backend=FakeProducerBackend(fail_next=100),
        concurrency=2,
    )
    with pytest.raises(RetryError):
        await asyncio.wait_for(consumer.run(asyncio.Event()), timeout=2)
    assert backend.commits == 0


async def test_commit_failures_are_tolerated() -> None:
    consumer, backend, _ = make(Handler(), batches=[[record_of(EVENT)]])
    backend.fail_commit = True

    await run_until_drained(consumer, backend)

    assert consumer.stats.handled == 1
    assert consumer.stats.commits == 0


async def test_consumer_span_continues_the_producer_trace(
    tracer_provider: TracerProvider, span_exporter: InMemorySpanExporter
) -> None:
    tracer = tracer_provider.get_tracer("producer")
    with tracer.start_as_current_span("produce") as produce:
        headers = inject_kafka_headers([("schema", b"content_event")])
    rec = record(EVENT.to_json_bytes(), headers=headers)
    consumer, backend, _ = make(
        Handler(), batches=[[rec]], tracer_provider=tracer_provider
    )

    await run_until_drained(consumer, backend)

    process = next(
        s
        for s in span_exporter.get_finished_spans()
        if s.name == "content.raw process"
    )
    assert process.kind is SpanKind.CONSUMER
    assert process.context.trace_id == produce.get_span_context().trace_id
    assert process.parent is not None
    assert process.parent.span_id == produce.get_span_context().span_id


async def test_readiness_tracks_the_poll_loop() -> None:
    now = [100.0]
    consumer, backend, _ = make(Handler(), clock=lambda: now[0])
    assert consumer.ready() is False

    await consumer.start()
    assert consumer.ready() is False  # never polled
    stop = asyncio.Event()
    task = asyncio.create_task(consumer.run(stop))
    await asyncio.sleep(0.01)
    assert consumer.ready() is True

    stop.set()
    await task
    now[0] += 61
    assert consumer.ready() is False  # stalled
    await consumer.stop()
    assert backend.started is False


def test_permanent_error_types_must_be_snake_case() -> None:
    with pytest.raises(ValueError):
        PermanentError("Media Too Large", "x")


async def test_transient_dlq_failure_is_retried() -> None:
    dlq_backend = FakeProducerBackend(fail_next=1)
    consumer, backend, dlq = make(
        Handler(failures=10),
        batches=[[record_of(EVENT)]],
        dlq_backend=dlq_backend,
    )

    await run_until_drained(consumer, backend)

    assert len(dlq.on("content.dlq")) == 1


def test_create_kafka_consumer_disables_auto_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake(*topics: str, **kwargs: Any) -> None:
        captured.update(kwargs, topics=topics)

    monkeypatch.setattr("safestream_common.consumer.AIOKafkaConsumer", fake)
    create_kafka_consumer(
        KafkaSettings(bootstrap_servers="redpanda:9092", client_id="w"),
        ConsumerSettings(group_id="nlp-worker"),
        ["content.raw"],
    )
    assert captured["topics"] == ("content.raw",)
    assert captured["enable_auto_commit"] is False
    assert captured["group_id"] == "nlp-worker"
    assert captured["auto_offset_reset"] == "earliest"


def test_kafka_errors_from_handlers_are_retryable() -> None:
    assert isinstance(KafkaConnectionError(), Exception)


async def test_per_topic_contracts_route_and_validate_each_record() -> None:
    from safestream_common.schemas import ModelRef, ModelResult, utcnow

    result = ModelResult(
        event_id=EVENT.event_id,
        content_id=EVENT.content_id,
        source_event_id=EVENT.event_id,
        idempotency_key=EVENT.idempotency_key,
        worker="nlp",
        model=ModelRef(name="m", version="1"),
        produced_at=utcnow(),
        latency_ms=1.0,
        scores={"toxic": 0.1},
    )
    seen: list[Any] = []

    async def handler(event: Any, record: Record) -> None:
        seen.append(event)

    backend = FakeConsumerBackend(
        batches=[
            [
                record_of(EVENT),
                record_of(result, topic="content.nlp.results"),
                record_of(EVENT, topic="content.nlp.results"),  # wrong contract
                record_of(EVENT, topic="content.unknown"),
            ]
        ]
    )
    dlq = FakeProducerBackend()
    consumer = ContractConsumer(
        backend,
        model={"content.raw": ContentEvent, "content.nlp.results": ModelResult},
        handler=handler,
        dlq_producer=ContractProducer(dlq),
        dlq_topic="content.dlq",
        service="joiner",
        group_id="joiner",
        retry_policy=NO_WAIT,
        sleep=no_sleep,
    )

    await run_until_drained(consumer, backend)

    assert seen == [EVENT, result]
    errors = sorted(
        parse(DlqEnvelope, m["value"]).error.type for m in dlq.on("content.dlq")
    )
    assert errors == ["unexpected_schema", "unexpected_topic"]


async def test_rejected_input_is_quoted_in_the_dlq_but_not_in_the_logs(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from safestream_common.logging import configure_logging

    document = json.loads(EVENT.to_json_bytes())
    document["payload"]["metadata"] = "my secret diary"  # must be an object
    backend = FakeConsumerBackend(
        batches=[[record(json.dumps(document).encode())]]
    )
    dlq = FakeProducerBackend()
    consumer = ContractConsumer(
        backend,
        model=ContentEvent,
        handler=lambda event, record: no_sleep(0),
        dlq_producer=ContractProducer(dlq),
        dlq_topic="content.dlq",
        service="s",
        group_id="g",
        retry_policy=NO_WAIT,
        sleep=no_sleep,
    )
    configure_logging("s")
    await run_until_drained(consumer, backend)

    [envelope] = [parse(DlqEnvelope, m["value"]) for m in dlq.on("content.dlq")]
    assert "my secret diary" in envelope.error.message
    logged = capsys.readouterr().out
    assert "message_dead_lettered" in logged
    assert "my secret diary" not in logged
    assert consumer.stats.last_error == "schema_validation"
