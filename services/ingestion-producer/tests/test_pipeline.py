# services/ingestion-producer/tests/test_pipeline.py
"""The ingestion loop: ordering, contracts, retries, limits and pacing."""

import asyncio
import json
import random
from collections.abc import Iterable
from typing import Any

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)
from producer_fakes import (
    FakeKafka,
    FakeMedia,
    instant_pacer,
    no_sleep,
    seeded,
)

from ingestion_producer.pipeline import IngestionPipeline, Pacer, Stats
from ingestion_producer.sources import ImageItem, TextItem
from safestream_common.config import TopicSettings
from safestream_common.kafka import ContractProducer
from safestream_common.retry import RetryPolicy
from safestream_common.schemas import ContentEvent, GroundTruth, parse

TEXT = TextItem(
    text="hello there", source="api", metadata={"dataset": "synthetic"}
)
LABELLED = TextItem(
    text="labelled",
    source="jigsaw",
    metadata={"dataset": "jigsaw", "upstream_id": "a1"},
    labels={"toxic": 1, "insult": 0},
    taxonomy="jigsaw_toxic_comment",
)
IMAGE = ImageItem(
    data=b"\x89PNG fake",
    mime_type="image/png",
    extension="png",
    source="image-dataset",
    metadata={"dataset": "synthetic", "width": 4, "height": 4},
)


def pipeline(
    kafka: FakeKafka,
    media: FakeMedia,
    *,
    text: Iterable[TextItem] | None = (TEXT,),
    images: Iterable[ImageItem] | None = None,
    image_ratio: float = 0.0,
    loop: bool = False,
    max_events: int = 0,
    attempts: int = 3,
    tracer_provider: TracerProvider | None = None,
) -> IngestionPipeline:
    tracer = tracer_provider.get_tracer("t") if tracer_provider else None
    producer = ContractProducer(kafka, tracer=tracer)
    producer._started = True  # the fake needs no connection
    return IngestionPipeline(
        producer=producer,
        media=media,
        topics=TopicSettings(),
        text_source=text,
        image_source=images,
        image_ratio=image_ratio,
        loop=loop,
        max_events=max_events,
        retry_policy=RetryPolicy(
            attempts=attempts, base_delay_s=0, max_delay_s=0
        ),
        rng=seeded(),
        pacer=instant_pacer(),
        tracer=tracer,
        retry_sleep=no_sleep,
    )


async def run(p: IngestionPipeline) -> Stats:
    await asyncio.wait_for(p.run(asyncio.Event()), timeout=5)
    return p.stats


def decoded(message: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = json.loads(message["value"])
    return result


# -- text ---------------------------------------------------------------------


async def test_text_item_becomes_a_valid_content_event(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    stats = await run(pipeline(kafka, media))

    [msg] = kafka.on("content.raw")
    event = parse(ContentEvent, msg["value"])
    assert event.content_type == "text"
    assert event.payload.text == "hello there"
    assert event.payload.metadata == {"dataset": "synthetic"}
    assert msg["key"] == str(event.content_id).encode()
    assert stats.published == {"text": 1, "image": 0, "ground_truth": 0}
    assert stats.completed


async def test_labelled_text_publishes_ground_truth_after_content(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    await run(pipeline(kafka, media, text=[LABELLED]))

    assert kafka.events == [
        "publish:content.raw",
        "publish:content.ground_truth",
    ]
    content = parse(ContentEvent, kafka.on("content.raw")[0]["value"])
    truth = parse(GroundTruth, kafka.on("content.ground_truth")[0]["value"])
    assert truth.content_id == content.content_id
    assert truth.labels == {"toxic": 1, "insult": 0}
    assert truth.taxonomy == "jigsaw_toxic_comment"
    assert (
        kafka.on("content.ground_truth")[0]["key"]
        == str(content.content_id).encode()
    )


async def test_labels_never_leak_into_content_raw(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    await run(pipeline(kafka, media, text=[LABELLED]))
    raw = decoded(kafka.on("content.raw")[0])
    assert "labels" not in json.dumps(raw)
    assert "toxic" not in json.dumps(raw)


# -- images -------------------------------------------------------------------


async def test_image_is_uploaded_before_its_event_is_published(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    media.events = kafka.events
    await run(
        pipeline(kafka, media, text=None, images=[IMAGE], image_ratio=1.0)
    )

    [key] = media.objects
    assert kafka.events == [f"upload:{key}", "publish:content.raw"]

    event = parse(ContentEvent, kafka.on("content.raw")[0]["value"])
    assert event.content_type == "image"
    assert event.payload.media_ref == f"s3://raw-media/{key}"
    assert key.endswith(f"/{event.content_id}.png")
    stored = media.objects[key]
    assert stored["data"] == IMAGE.data
    assert stored["content_type"] == "image/png"
    assert stored["metadata"]["content-id"] == str(event.content_id)
    metadata = event.payload.metadata
    assert metadata is not None
    assert metadata["sha256"] == stored["metadata"]["sha256"]
    assert metadata["size_bytes"] == len(IMAGE.data)
    assert metadata["mime_type"] == "image/png"


async def test_upload_failure_skips_the_event(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    media.fail_next = 10
    stats = await run(
        pipeline(kafka, media, text=None, images=[IMAGE], image_ratio=1.0)
    )
    assert kafka.sent == []
    assert stats.failed["image"] == 1
    assert (
        stats.last_error is not None
        and "minio unavailable" in stats.last_error
    )


async def test_transient_upload_failure_is_retried(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    media.fail_next = 2
    stats = await run(
        pipeline(
            kafka,
            media,
            text=None,
            images=[IMAGE],
            image_ratio=1.0,
            attempts=3,
        )
    )
    assert stats.published["image"] == 1
    assert len(media.objects) == 1


# -- retries and failures -----------------------------------------------------


async def test_transient_kafka_errors_are_retried(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    kafka.fail_next = 2
    stats = await run(pipeline(kafka, media, attempts=3))
    assert stats.published["text"] == 1
    assert stats.failed["text"] == 0


async def test_persistent_kafka_errors_skip_the_item_and_continue(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    kafka.fail_next = 3  # exhausts attempts for the first item only
    second = TextItem(text="second", source="api")
    stats = await run(pipeline(kafka, media, text=[TEXT, second], attempts=3))

    assert stats.failed["text"] == 1
    assert stats.published["text"] == 1
    assert parse(ContentEvent, kafka.sent[0]["value"]).payload.text == "second"
    assert "KafkaConnectionError" in (stats.last_error or "")


async def test_ground_truth_failure_is_counted_separately(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    p = pipeline(kafka, media, text=[LABELLED], attempts=1)
    original = kafka.send_and_wait

    async def fail_ground_truth(topic: str, **kwargs: Any) -> None:
        if topic == "content.ground_truth":
            kafka.fail_next = 1
        await original(topic, **kwargs)

    kafka.send_and_wait = fail_ground_truth  # type: ignore[method-assign]
    stats = await run(p)

    assert stats.published == {"text": 1, "image": 0, "ground_truth": 0}
    assert stats.failed["ground_truth"] == 1


# -- selection, limits, looping ----------------------------------------------


async def test_max_events_stops_the_loop(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    stats = await run(pipeline(kafka, media, loop=True, max_events=7))
    assert stats.attempted == 7
    assert len(kafka.sent) == 7


async def test_without_loop_the_stream_ends_when_sources_are_exhausted(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    stats = await run(
        pipeline(
            kafka, media, text=[TEXT, TEXT], images=[IMAGE], image_ratio=0.5
        )
    )
    assert stats.published["text"] == 2
    assert stats.published["image"] == 1
    assert stats.completed


async def test_looping_restarts_an_exhausted_source(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    stats = await run(
        pipeline(kafka, media, text=[TEXT], loop=True, max_events=3)
    )
    assert stats.published["text"] == 3


async def test_empty_source_with_loop_does_not_spin_forever(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    stats = await run(pipeline(kafka, media, text=[], loop=True))
    assert stats.attempted == 0
    assert stats.completed


async def test_image_ratio_controls_the_mix(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    stats = await run(
        pipeline(
            kafka,
            media,
            text=[TEXT],
            images=[IMAGE],
            image_ratio=0.25,
            loop=True,
            max_events=400,
        )
    )
    share = stats.published["image"] / stats.attempted
    assert 0.18 < share < 0.32


def test_ratio_zero_disables_images(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    p = pipeline(
        kafka, media, text=[TEXT], images=[IMAGE], image_ratio=0.0, loop=True
    )
    kinds = {p.next_item()[0] for _ in range(50)}  # type: ignore[index]
    assert kinds == {"text"}


def test_no_enabled_source_is_rejected(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    with pytest.raises(ValueError, match="at least one source"):
        pipeline(kafka, media, text=None, images=None)


async def test_stop_event_ends_the_loop(
    kafka: FakeKafka, media: FakeMedia
) -> None:
    p = pipeline(kafka, media, loop=True)
    stop = asyncio.Event()
    stop.set()
    await asyncio.wait_for(p.run(stop), timeout=1)
    assert p.stats.attempted == 0
    assert p.stats.completed


# -- tracing ------------------------------------------------------------------


async def test_each_item_gets_a_span_parenting_the_publish(
    kafka: FakeKafka,
    media: FakeMedia,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    await run(pipeline(kafka, media, tracer_provider=tracer_provider))

    spans = {s.name: s for s in span_exporter.get_finished_spans()}
    ingest, publish = spans["ingest text"], spans["content.raw publish"]
    assert publish.parent is not None
    assert publish.parent.span_id == ingest.context.span_id
    traceparent = dict(kafka.sent[0]["headers"])["traceparent"].decode()
    assert traceparent.split("-")[1] == format(ingest.context.trace_id, "032x")


# -- pacer ---------------------------------------------------------------------


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(round(seconds, 6))
        self.now += seconds


async def test_pacer_spaces_calls_at_the_configured_rate() -> None:
    clock = FakeClock()
    pacer = Pacer(4.0, clock=clock, sleep=clock.sleep)
    for _ in range(4):
        await pacer.wait()
    assert clock.sleeps == [0.25, 0.25, 0.25]


async def test_pacer_does_not_burst_after_a_stall() -> None:
    clock = FakeClock()
    pacer = Pacer(10.0, clock=clock, sleep=clock.sleep, max_lag_s=1.0)
    await pacer.wait()
    clock.now += 5.0  # e.g. a long retry
    await pacer.wait()
    await pacer.wait()
    assert clock.sleeps == [0.1]


def test_pacer_rejects_non_positive_rates() -> None:
    with pytest.raises(ValueError):
        Pacer(0)


def test_stats_attempted_excludes_ground_truth() -> None:
    stats = Stats()
    stats.published.update(text=2, image=1, ground_truth=2)
    stats.failed.update(text=1, ground_truth=1)
    assert stats.attempted == 4
    assert stats.as_dict()["attempted"] == 4


def test_seeded_rng_is_stable() -> None:
    assert seeded().random() == random.Random(1234).random()
