# shared/python/safestream_common/inference.py
"""The idempotent inference step shared by every inference worker (ADR-0014).

For each `content_event` the handler:

1. skips events of other content types (an NLP worker ignores images);
2. looks up `(idempotency_key, worker)` in the result repository and, on a hit,
   re-publishes the stored result without running the model again;
3. otherwise runs the model, persists the result (the unique constraint makes
   concurrent duplicates harmless) and publishes it.

A crash between persisting and publishing is repaired by the replay: the
second delivery finds the stored result and publishes it. Results always go
to a `content.*.results` topic, never to `content.decisions` (rule 4).
"""

import statistics
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol
from uuid import uuid4

from opentelemetry import trace
from opentelemetry.trace import Tracer
from pydantic import ValidationError

from safestream_common import metrics
from safestream_common.config import TopicSettings
from safestream_common.consumer import PermanentError, Record
from safestream_common.kafka import ContractProducer
from safestream_common.logging import get_logger
from safestream_common.schemas import (
    ContentEvent,
    ContentType,
    ModelRef,
    ModelResult,
    Neighbour,
    Worker,
    utcnow,
)

_log = get_logger(__name__)


class ResultRepository(Protocol):
    async def find(
        self, idempotency_key: str, worker: Worker
    ) -> ModelResult | None: ...

    async def save(
        self, result: ModelResult, *, source_occurred_at: datetime
    ) -> tuple[ModelResult, bool]:
        """Insert unless `(idempotency_key, worker)` exists.

        Returns the stored result and whether this call created it.
        """
        ...


@dataclass(frozen=True, slots=True)
class Prediction:
    scores: dict[str, float] | None = None
    neighbours: list[Neighbour] | None = None


Predict = Callable[[ContentEvent], Awaitable[Prediction]]


@dataclass
class InferenceStats:
    processed: int = 0
    skipped: int = 0
    duplicates: int = 0
    latencies_ms: deque[float] = field(
        default_factory=lambda: deque(maxlen=2_000)
    )

    def as_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "processed": self.processed,
            "skipped": self.skipped,
            "duplicates": self.duplicates,
        }
        samples = sorted(self.latencies_ms)
        if samples:
            data["inference_ms"] = {
                "samples": len(samples),
                "p50": round(statistics.median(samples), 2),
                "p95": round(_percentile(samples, 0.95), 2),
                "max": round(samples[-1], 2),
            }
        return data


def _percentile(sorted_samples: list[float], q: float) -> float:
    """Nearest-rank percentile of already sorted samples."""
    index = max(
        0, min(len(sorted_samples) - 1, round(q * len(sorted_samples)) - 1)
    )
    return sorted_samples[index]


class InferenceHandler:
    def __init__(
        self,
        *,
        worker: Worker,
        accepts: ContentType,
        model: ModelRef,
        predict: Predict,
        repository: ResultRepository,
        producer: ContractProducer,
        results_topic: str,
        tracer: Tracer | None = None,
        clock: Callable[[], float] = time.perf_counter,
    ) -> None:
        if results_topic == TopicSettings().decisions:
            raise ValueError(
                "workers must never publish to the decisions topic (rule 4)"
            )
        self._worker = worker
        self._accepts = accepts
        self._model = model
        self._predict = predict
        self._repository = repository
        self._producer = producer
        self._results_topic = results_topic
        self._tracer = tracer or trace.get_tracer(__name__)
        self._clock = clock
        self.stats = InferenceStats()

    async def __call__(self, event: ContentEvent, record: Record) -> None:
        if event.content_type != self._accepts:
            self.stats.skipped += 1
            return

        existing = await self._repository.find(
            event.idempotency_key, self._worker
        )
        if existing is not None:
            self.stats.duplicates += 1
            _log.info(
                "duplicate_republished",
                content_id=str(event.content_id),
                idempotency_key=event.idempotency_key,
            )
            await self._producer.publish(self._results_topic, existing)
            return

        started = self._clock()
        with self._tracer.start_as_current_span(
            "infer",
            attributes={
                "safestream.worker": self._worker,
                "safestream.model.name": self._model.name,
                "safestream.model.version": self._model.version,
            },
        ):
            prediction = await self._predict(event)
        latency_ms = (self._clock() - started) * 1000

        try:
            result = ModelResult(
                event_id=uuid4(),
                content_id=event.content_id,
                source_event_id=event.event_id,
                idempotency_key=event.idempotency_key,
                worker=self._worker,
                model=self._model,
                produced_at=utcnow(),
                latency_ms=round(latency_ms, 3),
                scores=prediction.scores,
                neighbours=prediction.neighbours,
            )
        except ValidationError as exc:
            # Deterministic: retrying the same model on the same input cannot fix it.
            raise PermanentError("invalid_result", str(exc)) from exc

        stored, created = await self._repository.save(
            result, source_occurred_at=event.occurred_at
        )
        if created:
            self.stats.processed += 1
            self.stats.latencies_ms.append(latency_ms)
            metrics.inference(
                self._worker,
                self._model.name,
                self._model.version,
                latency_ms / 1000,
                stored.scores,
            )
        else:
            self.stats.duplicates += 1
        await self._producer.publish(self._results_topic, stored)
