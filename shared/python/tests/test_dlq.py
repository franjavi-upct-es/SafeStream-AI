# shared/python/tests/test_dlq.py
"""Choosing and rebuilding dead letters (safestream_common.dlq)."""

from datetime import timedelta

import pytest

from safestream_common.config import TopicSettings
from safestream_common.consumer import ContractConsumer
from safestream_common.dlq import (
    REPLAYED_FROM,
    Selection,
    details,
    main,
    original_record,
    replay,
    select,
    table,
)
from safestream_common.kafka import ContractProducer
from safestream_common.retry import RetryPolicy
from safestream_common.schemas import ContentEvent, DlqEnvelope, parse, utcnow
from safestream_common.testing import (
    FakeConsumerBackend,
    FakeProducerBackend,
    record,
    record_of,
)

SECRET = "my phone is 555-0100"
TOPICS = TopicSettings()
ALLOWED = frozenset(TOPICS.all()) - {TOPICS.dlq}


def letter(
    error: str = "retries_exhausted",
    *,
    service: str = "nlp-worker",
    topic: str = "content.raw",
    age_s: int = 0,
    headers: list[tuple[str, bytes | None]] | None = None,
) -> DlqEnvelope:
    return DlqEnvelope.from_failed_record(
        service=service,
        consumer_group=service,
        topic=topic,
        partition=0,
        offset=7,
        key=b"k",
        value=f'{{"text": "{SECRET}"}}'.encode(),
        headers=headers or [],
        error_type=error,
        error_message=f"boom: {SECRET}",
        attempts=3,
    ).model_copy(update={"failed_at": utcnow() - timedelta(seconds=age_s)})


def retry_of(envelope: DlqEnvelope) -> DlqEnvelope:
    _, _, headers = original_record(envelope)
    return letter(headers=list(headers))


def test_filters_combine_and_the_oldest_goes_first() -> None:
    new, old = letter(), letter(age_s=60)
    other = letter(service="cv-worker")
    found = select(
        [new, other, old],
        Selection(
            error_types=frozenset({"retries_exhausted"}),
            services=frozenset({"nlp-worker"}),
        ),
    )
    assert found == [old, new]
    assert select([new], Selection(topics=frozenset({"content.audit"}))) == []


def test_what_a_replay_cannot_fix_must_be_named() -> None:
    broken = letter("schema_validation")
    everything = Selection(services=frozenset({"nlp-worker"}))
    assert select([broken], everything) == []
    by_type = Selection(error_types=frozenset({"schema_validation"}))
    by_id = Selection(event_ids=frozenset({str(broken.event_id)}))
    assert select([broken], by_type) == select([broken], by_id) == [broken]


def test_a_letter_that_failed_again_is_replaced_by_the_newer_one() -> None:
    first = letter(age_s=60)
    second = retry_of(first)
    third = retry_of(second)
    everything = Selection(topics=frozenset({"content.raw"}))
    assert select([first, second, third], everything) == [third]
    text = table([first, second, third])
    assert text.count("failed again") == 2 and "is a retry" in text


def test_the_original_comes_back_byte_for_byte() -> None:
    envelope = letter(
        headers=[("schema", b"content_event"), ("raw", b"\xff\xfe")]
    )
    key, value, headers = original_record(envelope)
    assert key == b"k" and SECRET.encode() in value
    assert dict(headers) == {
        "schema": b"content_event",
        "raw": b"\xff\xfe",
        REPLAYED_FROM: str(envelope.event_id).encode(),
    }


async def test_replays_only_go_to_known_topics() -> None:
    producer = FakeProducerBackend()
    assert await replay([letter()], producer, ALLOWED) == 1
    assert producer.sent[0]["topic"] == "content.raw"
    for topic in ("somewhere.else", TOPICS.dlq):
        with pytest.raises(ValueError, match="not a SafeStream topic"):
            await replay([letter(topic=topic)], producer, ALLOWED)
    assert len(producer.sent) == 1


async def test_a_consumer_accepts_what_was_replayed() -> None:
    """The whole circle: fail, dead-letter, replay, succeed."""
    event = ContentEvent.new_text("hello", source="api")
    healthy = False
    handled: list[ContentEvent] = []

    async def handler(received: ContentEvent, _: object) -> None:
        if not healthy:
            raise ConnectionError("database down")
        handled.append(received)

    backend = FakeProducerBackend()
    consumer = ContractConsumer(
        FakeConsumerBackend(),
        model=ContentEvent,
        handler=handler,
        dlq_producer=ContractProducer(backend),
        dlq_topic=TOPICS.dlq,
        service="nlp-worker",
        group_id="nlp-worker",
        retry_policy=RetryPolicy(
            attempts=1, base_delay_s=0.01, max_delay_s=0.01
        ),
    )
    await consumer.process(record_of(event))
    [dead] = [parse(DlqEnvelope, m["value"]) for m in backend.on(TOPICS.dlq)]

    healthy = True
    await replay([dead], backend, ALLOWED)
    [sent] = backend.on(dead.source.topic)
    await consumer.process(
        record(sent["value"], headers=sent["headers"], key=sent["key"])
    )
    assert handled == [event]


def test_the_list_never_shows_content_but_show_does() -> None:
    envelope = letter()
    assert SECRET not in table([envelope])
    assert SECRET in details(envelope)
    assert table([]) == "The dead-letter queue is empty."


def test_replaying_needs_a_filter(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        main(["replay", "--yes"])
    assert "say what to replay" in capsys.readouterr().err
