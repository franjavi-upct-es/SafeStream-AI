# shared/python/tests/test_inference.py
"""InferenceHandler: skip, dedupe, persist, publish, and the rule-4 guard."""

from uuid import uuid4

import pytest

from safestream_common.consumer import PermanentError
from safestream_common.inference import (
    InferenceHandler,
    InferenceStats,
    Prediction,
)
from safestream_common.kafka import ContractProducer
from safestream_common.schemas import (
    ContentEvent,
    ModelRef,
    ModelResult,
    Neighbour,
    parse,
)
from safestream_common.testing import (
    FakeProducerBackend,
    InMemoryResultRepository,
    record_of,
)

MODEL = ModelRef(name="toxic-bert", version="4d6c22e")
TEXT = ContentEvent.new_text("hello", source="api")
IMAGE = ContentEvent.new_image("s3://raw-media/a.png", source="image-dataset")


class Predictor:
    def __init__(self, scores: dict[str, float] | None = None) -> None:
        self.calls = 0
        self.scores = (
            scores if scores is not None else {"toxic": 0.12, "insult": 0.03}
        )

    async def __call__(self, event: ContentEvent) -> Prediction:
        self.calls += 1
        return Prediction(scores=self.scores)


def handler(
    repo: InMemoryResultRepository,
    kafka: FakeProducerBackend,
    predictor: Predictor,
    **kwargs: object,
) -> InferenceHandler:
    params: dict[str, object] = {
        "worker": "nlp",
        "accepts": "text",
        "model": MODEL,
        "predict": predictor,
        "repository": repo,
        "producer": ContractProducer(kafka),
        "results_topic": "content.nlp.results",
        **kwargs,
    }
    return InferenceHandler(**params)  # type: ignore[arg-type]


async def test_result_is_persisted_and_published() -> None:
    repo, kafka, predictor = (
        InMemoryResultRepository(),
        FakeProducerBackend(),
        Predictor(),
    )
    h = handler(repo, kafka, predictor)

    await h(TEXT, record_of(TEXT))

    [message] = kafka.on("content.nlp.results")
    result = parse(ModelResult, message["value"])
    assert result.content_id == TEXT.content_id
    assert result.source_event_id == TEXT.event_id
    assert result.idempotency_key == TEXT.idempotency_key
    assert result.worker == "nlp"
    assert result.model == MODEL
    assert result.scores == {"toxic": 0.12, "insult": 0.03}
    assert result.latency_ms >= 0
    assert repo.rows[(TEXT.idempotency_key, "nlp")] == result
    assert repo.occurred[(TEXT.idempotency_key, "nlp")] == TEXT.occurred_at
    assert message["key"] == str(TEXT.content_id).encode()
    assert h.stats.processed == 1


async def test_other_content_types_are_skipped() -> None:
    repo, kafka, predictor = (
        InMemoryResultRepository(),
        FakeProducerBackend(),
        Predictor(),
    )
    h = handler(repo, kafka, predictor)

    await h(IMAGE, record_of(IMAGE))

    assert predictor.calls == 0
    assert kafka.sent == []
    assert h.stats.skipped == 1


async def test_redelivery_republishes_without_inference() -> None:
    repo, kafka, predictor = (
        InMemoryResultRepository(),
        FakeProducerBackend(),
        Predictor(),
    )
    h = handler(repo, kafka, predictor)

    await h(TEXT, record_of(TEXT))
    await h(TEXT, record_of(TEXT))

    assert predictor.calls == 1
    first, second = kafka.documents("content.nlp.results")
    assert first == second
    assert len(repo.rows) == 1
    assert h.stats.duplicates == 1


async def test_concurrent_duplicate_publishes_the_stored_result() -> None:
    repo, kafka, predictor = (
        InMemoryResultRepository(),
        FakeProducerBackend(),
        Predictor(),
    )
    h = handler(repo, kafka, predictor)
    await h(TEXT, record_of(TEXT))
    stored = repo.rows[(TEXT.idempotency_key, "nlp")]

    repo.race = True  # another replica passed the lookup at the same time
    await h(TEXT, record_of(TEXT))

    assert predictor.calls == 2
    assert [parse(ModelResult, m["value"]).event_id for m in kafka.sent] == [
        stored.event_id,
        stored.event_id,
    ]
    assert h.stats.processed == 1
    assert h.stats.duplicates == 1


async def test_publish_failure_propagates_for_retry() -> None:
    repo, predictor = InMemoryResultRepository(), Predictor()
    kafka = FakeProducerBackend(fail_next=1)
    h = handler(repo, kafka, predictor)

    with pytest.raises(Exception, match="broker unavailable"):
        await h(TEXT, record_of(TEXT))
    # The result is stored, so the retry only republishes it.
    await h(TEXT, record_of(TEXT))
    assert predictor.calls == 1
    assert len(kafka.on("content.nlp.results")) == 1


async def test_invalid_model_output_is_permanent() -> None:
    repo, kafka = InMemoryResultRepository(), FakeProducerBackend()
    h = handler(repo, kafka, Predictor(scores={"Not Snake": 0.5}))

    with pytest.raises(PermanentError) as info:
        await h(TEXT, record_of(TEXT))
    assert info.value.error_type == "invalid_result"
    assert repo.rows == {}


async def test_embedding_style_predictions_carry_neighbours() -> None:
    repo, kafka = InMemoryResultRepository(), FakeProducerBackend()

    class Neighbours:
        async def __call__(self, event: ContentEvent) -> Prediction:
            return Prediction(
                neighbours=[
                    Neighbour(
                        content_id=uuid4(),
                        similarity=0.9,
                        category="insult",
                        decision="block",
                    )
                ]
            )

    h = handler(
        repo,
        kafka,
        Predictor(),
        worker="embedding",
        predict=Neighbours(),
        results_topic="content.embedding.results",
    )
    await h(TEXT, record_of(TEXT))
    [result] = [parse(ModelResult, m["value"]) for m in kafka.sent]
    assert result.neighbours is not None and result.scores is None


def test_workers_cannot_target_the_decisions_topic() -> None:
    with pytest.raises(ValueError, match="rule 4"):
        handler(
            InMemoryResultRepository(),
            FakeProducerBackend(),
            Predictor(),
            results_topic="content.decisions",
        )


def test_stats_percentiles() -> None:
    stats = InferenceStats()
    assert "inference_ms" not in stats.as_dict()
    stats.latencies_ms.extend(float(v) for v in range(1, 101))
    summary = stats.as_dict()["inference_ms"]
    assert summary == {"samples": 100, "p50": 50.5, "p95": 95.0, "max": 100.0}
