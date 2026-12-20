# shared/python/tests/test_worker_app.py
"""create_worker_app: probes during startup, prepare-then-consume, shutdown."""

import asyncio
import logging
import time
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import Tracer

from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_common.consumer import ContractConsumer, Record
from safestream_common.inference import Prediction
from safestream_common.kafka import ContractProducer
from safestream_common.retry import RetryPolicy
from safestream_common.schemas import (
    ContentEvent,
    ModelRef,
    ModelResult,
    parse,
)
from safestream_common.testing import (
    FakeConsumerBackend,
    FakeProducerBackend,
    InMemoryResultRepository,
    record_of,
)
from safestream_common.worker_app import (
    WorkerRuntime,
    create_worker_app,
    inference_runtime,
)


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    logging.getLogger().handlers = []


def wait_until(predicate: Any, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("condition not met in time")


class Fixture:
    def __init__(self, *, prepare_fails: bool = False) -> None:
        self.prepared = asyncio.Event()
        self.release = False
        self.prepare_fails = prepare_fails
        self.closed = False
        self.handled: list[ContentEvent] = []
        self.backend = FakeConsumerBackend(
            batches=[[record_of(ContentEvent.new_text("hi", source="api"))]]
        )

    async def handle(self, event: ContentEvent, record: Record) -> None:
        self.handled.append(event)

    async def setup(self, tracer: Tracer) -> WorkerRuntime:
        consumer = ContractConsumer(
            self.backend,
            model=ContentEvent,
            handler=self.handle,
            dlq_producer=ContractProducer(FakeProducerBackend()),
            dlq_topic="content.dlq",
            service="unit",
            group_id="unit",
            retry_policy=RetryPolicy(attempts=1),
            tracer=tracer,
        )
        await consumer.start()

        async def prepare() -> None:
            while not self.release:
                await asyncio.sleep(0.005)
            if self.prepare_fails:
                raise RuntimeError("model download failed")
            self.prepared.set()

        async def model_loaded() -> bool:
            return self.prepared.is_set()

        async def close() -> None:
            await consumer.stop()
            self.closed = True

        return WorkerRuntime(
            consumer=consumer,
            checks={"model": model_loaded},
            prepare=prepare,
            close=close,
            status=lambda: {"model": "unit"},
        )


def client(fx: Fixture) -> TestClient:
    app = create_worker_app(
        ServiceSettings(service_name="unit-worker"),
        fx.setup,
        tracer_provider=TracerProvider(),
    )
    return TestClient(app)


def test_probes_answer_while_preparing_then_turn_ready() -> None:
    fx = Fixture()
    with client(fx) as c:
        assert c.get("/healthz").status_code == 200
        response = c.get("/readyz")
        assert response.status_code == 503
        assert response.json()["checks"] == {
            "model": "failed",
            "consumer": "failed",
        }
        assert c.get("/status").json()["phase"] == "preparing"

        fx.release = True
        wait_until(lambda: c.get("/readyz").status_code == 200)
        wait_until(lambda: fx.handled)
        status = c.get("/status").json()

    assert status["phase"] == "consuming"
    assert status["model"] == "unit"
    assert status["consumer"]["handled"] == 1
    assert fx.closed is True


def test_shutdown_while_preparing_does_not_wait_for_prepare() -> None:
    fx = Fixture()  # never released: prepare would spin forever
    started = time.monotonic()
    with client(fx) as c:
        assert c.get("/status").json()["phase"] == "preparing"
    assert time.monotonic() - started < 5
    assert fx.closed is True


def test_prepare_crash_is_reported() -> None:
    fx = Fixture(prepare_fails=True)
    fx.release = True
    with client(fx) as c:
        wait_until(lambda: c.get("/status").json()["phase"] == "crashed")
        status = c.get("/status").json()
        assert "model download failed" in status["error"]
        assert c.get("/readyz").status_code == 503
    assert fx.closed is True


# -- inference_runtime --------------------------------------------------------


def test_inference_runtime_consumes_after_the_model_loads() -> None:
    event = ContentEvent.new_text("hello", source="api")
    image = ContentEvent.new_image(
        "s3://raw-media/x.png", source="image-dataset"
    )
    producer_backend = FakeProducerBackend()
    consumer_backend = FakeConsumerBackend(
        batches=[[record_of(event), record_of(image)]]
    )
    repo = InMemoryResultRepository()
    gate = {"open": False}
    closed: list[bool] = []

    async def load() -> Any:
        while not gate["open"]:
            await asyncio.sleep(0.005)

        async def predict(e: ContentEvent) -> Prediction:
            return Prediction(scores={"toxic": 0.9})

        return predict

    async def on_close() -> None:
        closed.append(True)

    async def ping() -> bool:
        return True

    async def setup(tracer: Tracer) -> WorkerRuntime:
        return await inference_runtime(
            service_name="nlp-worker",
            worker="nlp",
            accepts="text",
            model=ModelRef(name="tiny", version="0"),
            load=load,
            repository=repo,
            kafka=KafkaSettings(bootstrap_servers="unused:1", client_id="t"),
            consumer_settings=ConsumerSettings(group_id="nlp-worker"),
            topics=TopicSettings(),
            results_topic="content.nlp.results",
            tracer=tracer,
            checks={"database": ping},
            on_close=on_close,
            producer_backend=producer_backend,
            consumer_backend=consumer_backend,
        )

    app = create_worker_app(
        ServiceSettings(service_name="nlp-worker"),
        setup,
        tracer_provider=TracerProvider(),
    )
    with TestClient(app) as c:
        checks = c.get("/readyz").json()["checks"]
        assert checks["model"] == "failed" and checks["database"] == "ok"
        assert (
            consumer_backend.batches
        )  # nothing consumed before the model loads

        gate["open"] = True
        wait_until(
            lambda: c.get("/status").json()["inference"]["processed"] == 1
        )
        status = c.get("/status").json()
        assert c.get("/readyz").status_code == 200

    assert status["inference"]["skipped"] == 1  # the image event
    assert status["model"] == {"name": "tiny", "version": "0"}
    [message] = producer_backend.on("content.nlp.results")
    assert parse(ModelResult, message["value"]).scores == {"toxic": 0.9}
    assert closed == [True]
    assert producer_backend.started is False


def test_extra_consumers_and_background_loops_run_and_report() -> None:
    from dataclasses import replace

    fx = Fixture()
    fx.release = True
    extra_backend = FakeConsumerBackend(
        batches=[[record_of(ContentEvent.new_text("extra", source="api"))]]
    )
    ticks: list[int] = []

    async def background(stop: asyncio.Event) -> None:
        while not stop.is_set():
            ticks.append(1)
            await asyncio.sleep(0.01)

    async def setup(tracer: Tracer) -> WorkerRuntime:
        runtime = await fx.setup(tracer)
        extra = ContractConsumer(
            extra_backend,
            model=ContentEvent,
            handler=fx.handle,
            dlq_producer=ContractProducer(FakeProducerBackend()),
            dlq_topic="content.dlq",
            service="unit",
            group_id="unit-extra",
            retry_policy=RetryPolicy(attempts=1),
        )
        await extra.start()
        return replace(
            runtime,
            extra_consumers={"decisions": extra},
            background=[background],
        )

    app = create_worker_app(
        ServiceSettings(service_name="unit-worker"),
        setup,
        tracer_provider=TracerProvider(),
    )
    with TestClient(app) as c:
        wait_until(lambda: len(fx.handled) == 2 and ticks)
        ready = c.get("/readyz").json()
        status = c.get("/status").json()

    assert ready["checks"]["consumer_decisions"] == "ok"
    assert status["consumer_decisions"]["handled"] == 1


def test_a_crashing_background_loop_crashes_the_worker() -> None:
    from dataclasses import replace

    fx = Fixture()
    fx.release = True

    async def broken(stop: asyncio.Event) -> None:
        raise RuntimeError("sweeper exploded")

    async def setup(tracer: Tracer) -> WorkerRuntime:
        return replace(await fx.setup(tracer), background=[broken])

    app = create_worker_app(
        ServiceSettings(service_name="unit-worker"),
        setup,
        tracer_provider=TracerProvider(),
    )
    with TestClient(app) as c:
        wait_until(lambda: c.get("/status").json()["phase"] == "crashed")
        assert "sweeper exploded" in c.get("/status").json()["error"]
