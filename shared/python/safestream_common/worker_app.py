# shared/python/safestream_common/worker_app.py
"""HTTP shell and lifecycle shared by Kafka-consuming workers.

A worker supplies a `setup(tracer)` coroutine that connects its clients and
returns a `WorkerRuntime`. The app then:

* serves `/healthz`, `/readyz` (the runtime's checks plus consumer liveness)
  and `/status` from the first second, so probes work during slow startup;
* runs `runtime.prepare()` (e.g. loading or downloading a model) and then the
  consumer loop as a background task;
* on shutdown, stops the loop, waits for the in-flight batch and closes
  the runtime.

If preparation or the loop crashes, readiness fails and, with
`exit_on_crash`, the process terminates so the orchestrator restarts it.
"""

# No `from __future__ import annotations`: FastAPI resolves annotations at
# runtime (v1 hardening learning).

import asyncio
import os
import signal
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from aiokafka.errors import KafkaError
from fastapi import FastAPI
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import Tracer

from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_common.consumer import (
    ConsumerBackend,
    ContractConsumer,
    create_kafka_consumer,
)
from safestream_common.health import ReadinessCheck, build_health_router
from safestream_common.inference import (
    InferenceHandler,
    Predict,
    ResultRepository,
)
from safestream_common.kafka import (
    ContractProducer,
    ProducerBackend,
    create_kafka_producer,
)
from safestream_common.logging import configure_logging, get_logger
from safestream_common.retry import RetryPolicy, retry_async
from safestream_common.schemas import (
    ContentEvent,
    ContentType,
    ModelRef,
    Worker,
)
from safestream_common.tracing import configure_tracing

_log = get_logger(__name__)

CONNECT_POLICY = RetryPolicy(attempts=10, base_delay_s=0.5, max_delay_s=5.0)


@dataclass
class WorkerRuntime:
    consumer: ContractConsumer[Any]
    checks: Mapping[str, ReadinessCheck]
    prepare: Callable[[], Awaitable[None]]
    close: Callable[[], Awaitable[None]]
    status: Callable[[], dict[str, Any]]


Setup = Callable[[Tracer], Awaitable[WorkerRuntime]]


def create_worker_app(
    service: ServiceSettings,
    setup: Setup,
    *,
    tracer_provider: TracerProvider | None = None,
    exit_on_crash: bool = False,
    shutdown_timeout_s: float = 30.0,
) -> FastAPI:
    checks: dict[str, ReadinessCheck] = {}
    state: dict[str, Any] = {"phase": "starting"}

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        configure_logging(service.service_name, service.log_level)
        provider = tracer_provider or configure_tracing(service)
        runtime = await setup(provider.get_tracer(service.service_name))
        app.state.runtime = runtime

        async def consumer_ready() -> bool:
            return runtime.consumer.ready()

        checks.update(runtime.checks)
        checks["consumer"] = consumer_ready

        stop = asyncio.Event()

        async def main() -> None:
            state["phase"] = "preparing"
            await runtime.prepare()
            state["phase"] = "consuming"
            _log.info("worker_consuming")
            await runtime.consumer.run(stop)
            state["phase"] = "stopped"

        task = asyncio.create_task(main(), name=f"{service.service_name}-main")

        def on_done(done: asyncio.Task[None]) -> None:
            if done.cancelled() or done.exception() is None:
                return
            state["phase"] = "crashed"
            state["error"] = repr(done.exception())
            _log.critical(
                "worker_crashed",
                error=repr(done.exception()),
                exc_info=done.exception(),
            )
            if exit_on_crash:
                os.kill(os.getpid(), signal.SIGTERM)

        task.add_done_callback(on_done)
        try:
            yield
        finally:
            stop.set()
            try:
                await asyncio.wait_for(task, timeout=shutdown_timeout_s)
            except (TimeoutError, asyncio.CancelledError):
                task.cancel()
            except Exception:
                pass  # already logged by on_done
            checks.clear()
            await runtime.close()
            provider.shutdown()
            _log.info("worker_stopped", **runtime.consumer.stats.as_dict())

    app = FastAPI(
        title=f"SafeStream {service.service_name}",
        version=service.service_version,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
    )
    app.include_router(build_health_router(checks))

    @app.get("/status", tags=["status"])
    async def status() -> dict[str, Any]:
        runtime: WorkerRuntime | None = getattr(app.state, "runtime", None)
        if runtime is None:
            return {"phase": state["phase"]}
        return {
            **state,
            "consumer": runtime.consumer.stats.as_dict(),
            **runtime.status(),
        }

    return app


async def inference_runtime(
    *,
    service_name: str,
    worker: Worker,
    accepts: ContentType,
    model: ModelRef,
    load: Callable[[], Awaitable[Predict]],
    repository: ResultRepository,
    kafka: KafkaSettings,
    consumer_settings: ConsumerSettings,
    topics: TopicSettings,
    results_topic: str,
    tracer: Tracer,
    checks: Mapping[str, ReadinessCheck],
    on_close: Callable[[], Awaitable[None]],
    producer_backend: ProducerBackend | None = None,
    consumer_backend: ConsumerBackend | None = None,
) -> WorkerRuntime:
    """Wire an inference worker: content.raw -> model -> results topic.

    `load()` runs during `prepare` (it may download weights) and returns the
    predict coroutine; until then the `model` readiness check fails and no
    message is consumed. One idempotent producer serves results and the DLQ.
    """
    producer = ContractProducer(
        producer_backend or create_kafka_producer(kafka), tracer=tracer
    )
    await retry_async(
        "kafka producer connect",
        producer.start,
        policy=CONNECT_POLICY,
        retry_on=(KafkaError, OSError),
    )

    loaded: dict[str, Predict] = {}

    async def predict(event: ContentEvent) -> Any:
        return await loaded["predict"](event)

    handler = InferenceHandler(
        worker=worker,
        accepts=accepts,
        model=model,
        predict=predict,
        repository=repository,
        producer=producer,
        results_topic=results_topic,
        tracer=tracer,
    )
    consumer = ContractConsumer(
        consumer_backend
        or create_kafka_consumer(kafka, consumer_settings, [topics.raw]),
        model=ContentEvent,
        handler=handler,
        dlq_producer=producer,
        dlq_topic=topics.dlq,
        service=service_name,
        group_id=consumer_settings.group_id,
        retry_policy=RetryPolicy(
            attempts=consumer_settings.retry_attempts,
            base_delay_s=consumer_settings.retry_base_delay_s,
            max_delay_s=max(
                consumer_settings.retry_max_delay_s,
                consumer_settings.retry_base_delay_s,
            ),
        ),
        poll_timeout_ms=consumer_settings.poll_timeout_ms,
        max_records=consumer_settings.max_poll_records,
        stall_after_s=consumer_settings.stall_after_s,
        tracer=tracer,
    )
    await retry_async(
        "kafka consumer connect",
        consumer.start,
        policy=CONNECT_POLICY,
        retry_on=(KafkaError, OSError),
    )

    async def prepare() -> None:
        _log.info("model_loading", model=model.name, version=model.version)
        loaded["predict"] = await load()
        _log.info("model_loaded", model=model.name, version=model.version)

    async def model_ready() -> bool:
        return "predict" in loaded

    async def results_topic_ready() -> bool:
        return await producer.topic_ready(results_topic)

    async def close() -> None:
        await consumer.stop()
        await producer.stop()
        await on_close()

    return WorkerRuntime(
        consumer=consumer,
        checks={
            "model": model_ready,
            "results_topic": results_topic_ready,
            **checks,
        },
        prepare=prepare,
        close=close,
        status=lambda: {
            "worker": worker,
            "model": model.model_dump(),
            "inference": handler.stats.as_dict(),
        },
    )
