# services/ingestion-producer/ingestion_producer/pipeline.py
"""The ingestion loop: pick a modality, take the next item, publish it.

Ordering guarantees:
  * image bytes are uploaded before the event that references them is
    published, so consumers never see a dangling `media_ref` (ADR-0003);
  * a `ground_truth` event is published only after its content event, keyed by
    the same `content_id` (ADR-0009).

Transient failures (broker, object storage) are retried with backoff; an item
that still fails is counted, logged and skipped so one bad item never stalls
the stream.
"""

import asyncio
import hashlib
import random
import time
from collections.abc import Awaitable, Callable, Iterable, Iterator
from dataclasses import dataclass, field
from typing import Any, Literal
from uuid import uuid4

from aiokafka.errors import KafkaError
from opentelemetry import trace
from opentelemetry.trace import Tracer

from ingestion_producer.media import (
    MediaStore,
    MediaStoreError,
    media_ref,
    object_key,
)
from ingestion_producer.sources import ImageItem, TextItem
from safestream_common.config import TopicSettings
from safestream_common.kafka import ContractProducer
from safestream_common.logging import get_logger
from safestream_common.retry import RetryError, RetryPolicy, retry_async
from safestream_common.schemas import (
    ContentEvent,
    Contract,
    ContractViolation,
    GroundTruth,
    utcnow,
)

_log = get_logger(__name__)

Kind = Literal["text", "image"]
KAFKA_RETRYABLE: tuple[type[BaseException], ...] = (
    KafkaError,
    OSError,
    TimeoutError,
)


@dataclass
class Stats:
    published: dict[str, int] = field(
        default_factory=lambda: {"text": 0, "image": 0, "ground_truth": 0}
    )
    failed: dict[str, int] = field(
        default_factory=lambda: {"text": 0, "image": 0, "ground_truth": 0}
    )
    last_error: str | None = None
    completed: bool = False
    crashed: bool = False

    @property
    def attempted(self) -> int:
        """Content items attempted (ground truth is not a separate item)."""
        return (
            self.published["text"]
            + self.published["image"]
            + self.failed["text"]
            + self.failed["image"]
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "published": dict(self.published),
            "failed": dict(self.failed),
            "attempted": self.attempted,
            "last_error": self.last_error,
            "completed": self.completed,
            "crashed": self.crashed,
        }


class Pacer:
    """Spaces calls to `wait()` at a fixed rate.

    After a stall longer than `max_lag_s` (slow broker, retries) the schedule
    resets instead of bursting to catch up.
    """

    def __init__(
        self,
        rate_per_s: float,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        max_lag_s: float = 1.0,
    ) -> None:
        if rate_per_s <= 0:
            raise ValueError("rate_per_s must be > 0")
        self._interval = 1.0 / rate_per_s
        self._clock = clock
        self._sleep = sleep
        self._max_lag_s = max_lag_s
        self._next: float | None = None

    async def wait(self) -> None:
        now = self._clock()
        if self._next is None or now - self._next > self._max_lag_s:
            self._next = now
        delay = self._next - now
        if delay > 0:
            await self._sleep(delay)
        self._next += self._interval


class _Stream[T]:
    """Iterates a re-iterable source, optionally restarting when exhausted."""

    def __init__(self, source: Iterable[T], loop: bool) -> None:
        self._source = source
        self._loop = loop
        self._iterator: Iterator[T] = iter(source)
        self.exhausted = False

    def next(self) -> T | None:
        if self.exhausted:
            return None
        try:
            return next(self._iterator)
        except StopIteration:
            if not self._loop:
                self.exhausted = True
                return None
        self._iterator = iter(self._source)
        try:
            return next(self._iterator)
        except StopIteration:  # an empty source can never produce
            self.exhausted = True
            return None


class IngestionPipeline:
    def __init__(
        self,
        *,
        producer: ContractProducer,
        media: MediaStore,
        topics: TopicSettings,
        text_source: Iterable[TextItem] | None,
        image_source: Iterable[ImageItem] | None,
        image_ratio: float,
        loop: bool,
        max_events: int,
        retry_policy: RetryPolicy,
        rng: random.Random,
        pacer: Pacer,
        tracer: Tracer | None = None,
        retry_sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if not 0.0 <= image_ratio <= 1.0:
            raise ValueError("image_ratio must be within [0, 1]")
        # A ratio of exactly 0 or 1 switches the other modality off entirely.
        self._text = (
            _Stream(text_source, loop)
            if text_source is not None and image_ratio < 1.0
            else None
        )
        self._image = (
            _Stream(image_source, loop)
            if image_source is not None and image_ratio > 0.0
            else None
        )
        if self._text is None and self._image is None:
            raise ValueError("at least one source must be enabled")
        self._producer = producer
        self._media = media
        self._topics = topics
        self._image_ratio = image_ratio
        self._max_events = max_events
        self._retry_policy = retry_policy
        self._rng = rng
        self._pacer = pacer
        self._tracer = tracer or trace.get_tracer(__name__)
        self._retry_sleep = retry_sleep
        self.stats = Stats()

    # -- selection ---------------------------------------------------------

    def _choose(self) -> Kind | None:
        text_ok = self._text is not None and not self._text.exhausted
        image_ok = self._image is not None and not self._image.exhausted
        if text_ok and image_ok:
            return (
                "image" if self._rng.random() < self._image_ratio else "text"
            )
        if text_ok:
            return "text"
        if image_ok:
            return "image"
        return None

    def next_item(self) -> tuple[Kind, TextItem | ImageItem] | None:
        """Next item to ingest, or None when every source is exhausted."""
        while (kind := self._choose()) is not None:
            stream: _Stream[Any] | None = (
                self._text if kind == "text" else self._image
            )
            assert stream is not None
            item = stream.next()
            if item is not None:
                return kind, item
        return None

    # -- publishing --------------------------------------------------------

    async def _publish(self, topic: str, event: Contract) -> None:
        await retry_async(
            f"publish {topic}",
            lambda: self._producer.publish(topic, event),
            policy=self._retry_policy,
            retry_on=KAFKA_RETRYABLE,
            sleep=self._retry_sleep,
            rng=self._rng,
        )

    def _record_failure(
        self, kind: str, exc: BaseException, **context: Any
    ) -> None:
        cause = exc.__cause__ if isinstance(exc, RetryError) else None
        detail = f"{type(exc).__name__}: {exc}"
        if cause is not None:
            detail += f" ({type(cause).__name__}: {cause})"
        self.stats.failed[kind] += 1
        self.stats.last_error = detail
        _log.error("ingest_failed", kind=kind, error=detail, **context)

    async def ingest_text(self, item: TextItem) -> None:
        event = ContentEvent.new_text(
            item.text, source=item.source, metadata=item.metadata or None
        )
        with self._tracer.start_as_current_span(
            "ingest text",
            attributes={
                "safestream.content_id": str(event.content_id),
                "safestream.source": item.source,
            },
        ):
            try:
                await self._publish(self._topics.raw, event)
            except (RetryError, ContractViolation) as exc:
                self._record_failure(
                    "text", exc, content_id=str(event.content_id)
                )
                return
            self.stats.published["text"] += 1

            if item.labels and item.taxonomy:
                truth = GroundTruth(
                    event_id=uuid4(),
                    content_id=event.content_id,
                    source=item.source,
                    taxonomy=item.taxonomy,
                    labels=dict(item.labels),  # type: ignore[arg-type]
                    occurred_at=utcnow(),
                )
                try:
                    await self._publish(self._topics.ground_truth, truth)
                except (RetryError, ContractViolation) as exc:
                    self._record_failure(
                        "ground_truth", exc, content_id=str(event.content_id)
                    )
                    return
                self.stats.published["ground_truth"] += 1

    async def ingest_image(self, item: ImageItem) -> None:
        content_id = uuid4()
        key = object_key(content_id, item.extension, utcnow())
        digest = hashlib.sha256(item.data).hexdigest()
        with self._tracer.start_as_current_span(
            "ingest image",
            attributes={
                "safestream.content_id": str(content_id),
                "safestream.source": item.source,
                "safestream.media.size_bytes": len(item.data),
            },
        ):
            try:
                with self._tracer.start_as_current_span("upload media"):
                    await retry_async(
                        f"upload {key}",
                        lambda: self._media.put(
                            key,
                            item.data,
                            content_type=item.mime_type,
                            metadata={
                                "content-id": str(content_id),
                                "sha256": digest,
                            },
                        ),
                        policy=self._retry_policy,
                        retry_on=(MediaStoreError,),
                        sleep=self._retry_sleep,
                        rng=self._rng,
                    )
                event = ContentEvent.new_image(
                    media_ref(self._media.bucket, key),
                    source=item.source,
                    content_id=content_id,
                    metadata={
                        **item.metadata,
                        "mime_type": item.mime_type,
                        "size_bytes": len(item.data),
                        "sha256": digest,
                    },
                )
                await self._publish(self._topics.raw, event)
            except (RetryError, ContractViolation) as exc:
                # An uploaded object whose event failed is an orphan; bucket
                # lifecycle rules (Phase 5) clean those up.
                self._record_failure(
                    "image", exc, content_id=str(content_id), key=key
                )
                return
            self.stats.published["image"] += 1

    # -- main loop ---------------------------------------------------------

    async def run(self, stop: asyncio.Event) -> None:
        _log.info("pipeline_started", max_events=self._max_events)
        while not stop.is_set():
            if self._max_events and self.stats.attempted >= self._max_events:
                _log.info(
                    "pipeline_max_events_reached", **self.stats.as_dict()
                )
                break
            await self._pacer.wait()
            nxt = self.next_item()
            if nxt is None:
                _log.info("pipeline_sources_exhausted", **self.stats.as_dict())
                break
            kind, item = nxt
            if kind == "text":
                assert isinstance(item, TextItem)
                await self.ingest_text(item)
            else:
                assert isinstance(item, ImageItem)
                await self.ingest_image(item)
        self.stats.completed = True
        _log.info("pipeline_stopped", **self.stats.as_dict())
