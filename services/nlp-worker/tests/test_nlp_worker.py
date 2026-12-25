# services/nlp-worker/tests/test_nlp_worker.py
"""nlp-worker end to end with a tiny model and in-memory Kafka/repository."""

import logging
import os
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from pydantic import SecretStr, ValidationError

from nlp_worker.app import create_app
from nlp_worker.config import AppSettings, WorkerSettings
from nlp_worker.model import load_text_predict
from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_common.schemas import (
    ContentEvent,
    DlqEnvelope,
    ModelResult,
    parse,
)
from safestream_common.testing import (
    FakeConsumerBackend,
    FakeProducerBackend,
    InMemoryResultRepository,
    record,
    record_of,
)
from safestream_db.settings import DatabaseSettings
from safestream_ml.config import load_models_config
from safestream_ml.testing import JIGSAW_LABELS, write_tiny_models

os.environ.setdefault("HF_HUB_DISABLE_PROGRESS_BARS", "1")
os.environ.setdefault("TRANSFORMERS_VERBOSITY", "error")
TOKEN = "x" * 32


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    logging.getLogger().handlers = []


@pytest.fixture(scope="module")
def models_yaml(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return write_tiny_models(tmp_path_factory.mktemp("models"))


def settings(models_yaml: Path) -> AppSettings:
    return AppSettings(
        service=ServiceSettings(service_name="nlp-worker"),
        kafka=KafkaSettings(
            bootstrap_servers="unused:9092", client_id="nlp-worker"
        ),
        consumer=ConsumerSettings(group_id="nlp-worker", retry_attempts=1),
        database=DatabaseSettings(
            host="unused",
            port=5432,
            db="x",
            user="x",
            password="x",  # type: ignore[arg-type]
        ),
        topics=TopicSettings(),
        worker=WorkerSettings(
            http_port=8080,
            models_config_path=models_yaml,
            explain_token=SecretStr(TOKEN),
        ),
    )


def wait_until(predicate: Any, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


def test_worker_settings_require_port_models_config_and_token() -> None:
    for name in (
        "WORKER_HTTP_PORT",
        "WORKER_MODELS_CONFIG_PATH",
        "WORKER_EXPLAIN_TOKEN",
    ):
        os.environ.pop(name, None)
    with pytest.raises(ValidationError) as info:
        WorkerSettings()  # type: ignore[call-arg]
    assert {e["loc"][0] for e in info.value.errors()} == {
        "http_port",
        "models_config_path",
        "explain_token",
    }


async def test_predict_adapter_scores_text(models_yaml: Path) -> None:
    spec = load_models_config(models_yaml).require("nlp")
    predict = await load_text_predict(spec)
    prediction = await predict(
        ContentEvent.new_text("hello world", source="api")
    )
    assert prediction.scores is not None
    assert list(prediction.scores) == list(JIGSAW_LABELS)
    assert prediction.neighbours is None


def test_worker_scores_text_skips_images_and_dead_letters_garbage(
    models_yaml: Path,
) -> None:
    text = ContentEvent.new_text("you are an idiot", source="jigsaw")
    image = ContentEvent.new_image(
        "s3://raw-media/a.png", source="image-dataset"
    )
    producer = FakeProducerBackend()
    consumer = FakeConsumerBackend(
        batches=[[record_of(text), record_of(image), record(b"{broken")]]
    )
    repo = InMemoryResultRepository()
    app = create_app(
        settings(models_yaml),
        producer_backend=producer,
        consumer_backend=consumer,
        repository=repo,
        repository_ping=repo.ping,
        tracer_provider=TracerProvider(),
    )

    with TestClient(app) as client:
        wait_until(
            lambda: (
                client.get("/status")
                .json()
                .get("consumer", {})
                .get("received")
                == 3
            )
        )
        status = client.get("/status").json()
        ready = client.get("/readyz")

    assert ready.status_code == 200, ready.json()
    assert status["inference"]["processed"] == 1
    assert status["inference"]["skipped"] == 1
    assert status["model"] == {"name": "tiny-nlp", "version": "tiny-0"}

    [message] = producer.on("content.nlp.results")
    result = parse(ModelResult, message["value"])
    assert result.worker == "nlp" and result.content_id == text.content_id
    assert result.model.name == "tiny-nlp"
    assert set(result.scores or {}) == set(JIGSAW_LABELS)
    assert repo.rows[(text.idempotency_key, "nlp")] == result
    assert producer.on("content.decisions") == []  # rule 4

    [dlq] = producer.on("content.dlq")
    assert parse(DlqEnvelope, dlq["value"]).service == "nlp-worker"
    assert consumer.commits >= 1


def test_database_outage_makes_the_worker_unready(models_yaml: Path) -> None:
    repo = InMemoryResultRepository()
    repo.healthy = False
    app = create_app(
        settings(models_yaml),
        producer_backend=FakeProducerBackend(),
        consumer_backend=FakeConsumerBackend(),
        repository=repo,
        repository_ping=repo.ping,
        tracer_provider=TracerProvider(),
    )
    with TestClient(app) as client:
        wait_until(
            lambda: client.get("/status").json()["phase"] == "consuming"
        )
        response = client.get("/readyz")
    assert response.status_code == 503
    assert response.json()["checks"]["database"] == "failed"


def test_missing_models_entry_fails_at_startup(tmp_path: Path) -> None:
    path = tmp_path / "models.yaml"
    path.write_text("cv:\n  name: x\n  uri: file:///m\n  task: single_label\n")
    with pytest.raises(ValueError, match="no `nlp` entry"):
        create_app(settings(path))


def test_empty_torch_threads_means_unset(models_yaml: Path) -> None:
    worker = WorkerSettings(
        http_port=8080,
        models_config_path=models_yaml,
        torch_threads="",  # type: ignore[arg-type]
        explain_token=SecretStr(TOKEN),
    )
    assert worker.torch_threads is None


def test_explain_highlights_words_behind_a_token(models_yaml: Path) -> None:
    app = create_app(
        settings(models_yaml),
        producer_backend=FakeProducerBackend(),
        consumer_backend=FakeConsumerBackend(),
        repository=InMemoryResultRepository(),
        repository_ping=InMemoryResultRepository().ping,
        tracer_provider=TracerProvider(),
    )
    auth = {"Authorization": f"Bearer {TOKEN}"}
    text = "you are an idiot"
    with TestClient(app) as client:
        wait_until(
            lambda: client.get("/status").json()["phase"] == "consuming"
        )
        missing = client.post("/v1/explain", json={"text": text})
        ok = client.post("/v1/explain", json={"text": text}, headers=auth)
        chosen = client.post(
            "/v1/explain",
            json={"text": text, "category": "insult"},
            headers=auth,
        )
        unknown = client.post(
            "/v1/explain",
            json={"text": text, "category": "nope"},
            headers=auth,
        )
        too_long = client.post(
            "/v1/explain", json={"text": "x" * 2001}, headers=auth
        )
    assert missing.status_code == 401
    assert ok.status_code == 200, ok.json()
    body = ok.json()
    assert body["model"] == {"name": "tiny-nlp", "version": "tiny-0"}
    assert body["category"] in JIGSAW_LABELS
    assert [text[s["start"] : s["end"]] for s in body["spans"]] == text.split()
    assert chosen.json()["category"] == "insult"
    assert unknown.status_code == 422 and too_long.status_code == 422


def test_explain_is_unavailable_while_the_model_loads(
    models_yaml: Path,
) -> None:
    import asyncio

    gate = asyncio.Event()

    async def slow(spec: Any) -> Any:
        await gate.wait()

    app = create_app(
        settings(models_yaml),
        producer_backend=FakeProducerBackend(),
        consumer_backend=FakeConsumerBackend(),
        repository=InMemoryResultRepository(),
        repository_ping=InMemoryResultRepository().ping,
        load=slow,
        tracer_provider=TracerProvider(),
    )
    with TestClient(app) as client:
        response = client.post(
            "/v1/explain",
            json={"text": "hi"},
            headers={"Authorization": f"Bearer {TOKEN}"},
        )
    assert response.status_code == 503
