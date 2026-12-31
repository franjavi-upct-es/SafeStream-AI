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
import contextlib
import os
import signal
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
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
from safestream_common.http import NATIVE_TELEMETRY_OFF, TelemetryMiddleware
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
from safestream_common.logging import get_logger
from safestream_common.retry import RetryPolicy, retry_async
from safestream_common.schemas import (
    ContentEvent,
    ContentType,
    ModelRef,
    Worker,
)
from safestream_common.telemetry import configure_telemetry

_log = get_logger(__name__)

CONNECT_POLICY = RetryPolicy(attempts=10, base_delay_s=0.5, max_delay_s=5.0)


Loop = Callable[[asyncio.Event], Coroutine[Any, Any, None]]


def every(
    interval_s: float,
    name: str,
    step: Callable[[], Awaitable[Any]],
    failures: dict[str, int],
) -> Loop:
    """A loop running `step` now and then every `interval_s` until stopped.

    A failed step is logged, counted in `failures` and tried again next time:
    a housekeeping job must not take the service down.
    """

    async def loop(stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await step()
            except Exception:
                failures[name] = failures.get(name, 0) + 1
                _log.error("job_failed", job=name, exc_info=True)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=interval_s)

    return loop


@dataclass
class WorkerRuntime:
    consumer: ContractConsumer[Any]
    checks: Mapping[str, ReadinessCheck]
    prepare: Callable[[], Awaitable[None]]
    close: Callable[[], Awaitable[None]]
    status: Callable[[], dict[str, Any]]
    # More consumers (own groups/topics), each with a `consumer_<name>` check.
    extra_consumers: Mapping[str, ContractConsumer[Any]] = field(
        default_factory=dict
    )
    # Long-running loops started after `prepare` (e.g. a timeout sweeper).
    background: Sequence[Loop] = ()


Setup = Callable[[Tracer], Awaitable[WorkerRuntime]]
ExtraConsumers = Callable[
    [ContractProducer], Awaitable[Mapping[str, ContractConsumer[Any]]]
]


async def start_consumer(
    backend: ConsumerBackend,
    *,
    model: Any,
    handler: Any,
    producer: ContractProducer,
    topics: TopicSettings,
    service_name: str,
    settings: ConsumerSettings,
    tracer: Tracer,
) -> ContractConsumer[Any]:
    """A `ContractConsumer` configured from `settings`, started with retries.

    `model` is one contract or a topic -> contract mapping; dead letters go to
    `topics.dlq` through `producer` (rule 6).
    """
    consumer: ContractConsumer[Any] = ContractConsumer(
        backend,
        model=model,
        handler=handler,
        dlq_producer=producer,
        dlq_topic=topics.dlq,
        service=service_name,
        group_id=settings.group_id,
        retry_policy=RetryPolicy(
            attempts=settings.retry_attempts,
            base_delay_s=settings.retry_base_delay_s,
            max_delay_s=max(
                settings.retry_max_delay_s, settings.retry_base_delay_s
            ),
        ),
        poll_timeout_ms=settings.poll_timeout_ms,
        max_records=settings.max_poll_records,
        concurrency=settings.concurrency,
        stall_after_s=settings.stall_after_s,
        tracer=tracer,
    )
    await retry_async(
        "kafka consumer connect",
        consumer.start,
        policy=CONNECT_POLICY,
        retry_on=(KafkaError, OSError),
    )
    return consumer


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
        telemetry = configure_telemetry(
            service, tracer_provider=tracer_provider
        )
        runtime = await setup(
            telemetry.tracer_provider.get_tracer(service.service_name)
        )
        app.state.runtime = runtime

        async def consumer_ready() -> bool:
            return runtime.consumer.ready()

        checks.update(runtime.checks)
        checks["consumer"] = consumer_ready
        for name, extra in runtime.extra_consumers.items():

            async def extra_ready(c: ContractConsumer[Any] = extra) -> bool:
                return c.ready()

            checks[f"consumer_{name}"] = extra_ready

        stop = asyncio.Event()

        async def main() -> None:
            state["phase"] = "preparing"
            await runtime.prepare()
            state["phase"] = "consuming"
            _log.info("worker_consuming")
            # One failing loop cancels the others and crashes the worker.
            async with asyncio.TaskGroup() as group:
                group.create_task(runtime.consumer.run(stop))
                for extra in runtime.extra_consumers.values():
                    group.create_task(extra.run(stop))
                for loop in runtime.background:
                    group.create_task(loop(stop))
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
            if state["phase"] == "preparing":
                # `prepare` (a model download, say) does not watch `stop`;
                # nothing was consumed yet, so there is nothing to drain.
                task.cancel()
            try:
                await asyncio.wait_for(task, timeout=shutdown_timeout_s)
            except (TimeoutError, asyncio.CancelledError):
                task.cancel()
            except Exception:
                pass  # already logged by on_done
            checks.clear()
            await runtime.close()
            _log.info("worker_stopped", **runtime.consumer.stats.as_dict())
            telemetry.shutdown()

    app = FastAPI(
        title=f"SafeStream {service.service_name}",
        version=service.service_version,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        telemetry=NATIVE_TELEMETRY_OFF,
    )
    app.add_middleware(TelemetryMiddleware, tracer_name=service.service_name)
    app.include_router(build_health_router(checks))

    @app.get("/status", tags=["status"])
    async def status() -> dict[str, Any]:
        runtime: WorkerRuntime | None = getattr(app.state, "runtime", None)
        if runtime is None:
            return {"phase": state["phase"]}
        extras = {
            f"consumer_{name}": c.stats.as_dict()
            for name, c in runtime.extra_consumers.items()
        }
        return {
            **state,
            "consumer": runtime.consumer.stats.as_dict(),
            **extras,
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
    extra_consumers: ExtraConsumers | None = None,
    register: Callable[[], Awaitable[Any]] | None = None,
) -> WorkerRuntime:
    """Wire an inference worker: content.raw -> model -> results topic.

    `load()` runs during `prepare` (it may download weights) and returns the
    predict coroutine; until then the `model` readiness check fails and no
    message is consumed. One idempotent producer serves results and the DLQ.
    `extra_consumers(producer)` may start more consumers (e.g. the
    embedding worker following `content.decisions`); they share that
    producer for their DLQ and are stopped on close.
    `register()` records which model is about to be served (ADR-0021). It runs
    before anything is consumed, and its failure stops the worker: a result
    whose model cannot be traced is worse than a late one.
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
    consumer = await start_consumer(
        consumer_backend
        or create_kafka_consumer(kafka, consumer_settings, [topics.raw]),
        model=ContentEvent,
        handler=handler,
        producer=producer,
        topics=topics,
        service_name=service_name,
        settings=consumer_settings,
        tracer=tracer,
    )
    extras = dict(await extra_consumers(producer)) if extra_consumers else {}

    async def prepare() -> None:
        _log.info("model_loading", model=model.name, version=model.version)
        predictor = await load()
        if register is not None:
            await register()
        loaded["predict"] = predictor
        _log.info("model_loaded", model=model.name, version=model.version)

    async def model_ready() -> bool:
        return "predict" in loaded

    async def results_topic_ready() -> bool:
        return await producer.topic_ready(results_topic)

    async def close() -> None:
        await consumer.stop()
        for extra in extras.values():
            await extra.stop()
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
        extra_consumers=extras,
    )
