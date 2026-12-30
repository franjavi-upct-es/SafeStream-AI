# services/mlops-worker/mlops_worker/app.py
"""Assemble the mlops-worker: settings -> runtime -> FastAPI probes.

GET /healthz   liveness
GET /readyz    consumer polling, database
GET /status    consumer counters, last model check, last retention run

One consumer stores `content.ground_truth`; two background loops check the
models and apply retention.
"""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from typing import Any, Protocol

from aiokafka.errors import KafkaError
from fastapi import FastAPI
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import Tracer

from mlops_worker.config import AppSettings
from mlops_worker.monitor import Monitor, Repository
from safestream_common import metrics
from safestream_common.consumer import (
    ConsumerBackend,
    Record,
    create_kafka_consumer,
)
from safestream_common.kafka import (
    ContractProducer,
    ProducerBackend,
    create_kafka_producer,
)
from safestream_common.logging import get_logger
from safestream_common.retry import retry_async
from safestream_common.schemas import GroundTruth, utcnow
from safestream_common.worker_app import (
    CONNECT_POLICY,
    WorkerRuntime,
    create_worker_app,
    start_consumer,
)
from safestream_db.mlops import GroundTruthRepository, MonitorRepository
from safestream_db.results import create_engine

_log = get_logger(__name__)


class TruthStore(Protocol):
    async def save(self, event: GroundTruth) -> bool: ...


@dataclass
class Stores:
    truth: TruthStore
    monitor: Repository
    purge: Callable[[], Awaitable[tuple[int, int]]]
    ping: Callable[[], Awaitable[bool]]
    close: Callable[[], Awaitable[None]]


def postgres_stores(settings: AppSettings) -> Stores:
    engine = create_engine(settings.database)
    monitor = MonitorRepository(engine)
    return Stores(
        truth=GroundTruthRepository(engine),
        monitor=monitor,
        purge=monitor.purge_expired,
        ping=monitor.ping,
        close=engine.dispose,
    )


Loop = Callable[[asyncio.Event], Coroutine[Any, Any, None]]


def every(
    interval_s: float,
    name: str,
    step: Callable[[], Awaitable[Any]],
    failures: dict[str, int],
) -> Loop:
    """A loop running `step` now and then every `interval_s` until stopped.

    A failed step is logged and tried again next time: neither job may take
    the service, and with it the other job, down.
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


def create_app(
    settings: AppSettings,
    *,
    producer_backend: ProducerBackend | None = None,
    consumer_backend: ConsumerBackend | None = None,
    stores: Stores | None = None,
    tracer_provider: TracerProvider | None = None,
    exit_on_crash: bool = False,
) -> FastAPI:
    """Production passes only settings; tests inject the I/O edges."""
    m = settings.mlops

    async def setup(tracer: Tracer) -> WorkerRuntime:
        store = stores or postgres_stores(settings)
        # Only for the DLQ: this service publishes nothing else.
        producer = ContractProducer(
            producer_backend or create_kafka_producer(settings.kafka),
            tracer=tracer,
        )
        await retry_async(
            "kafka producer connect",
            producer.start,
            policy=CONNECT_POLICY,
            retry_on=(KafkaError, OSError),
        )

        async def on_truth(event: GroundTruth, record: Record) -> None:
            await store.truth.save(event)

        consumer = await start_consumer(
            consumer_backend
            or create_kafka_consumer(
                settings.kafka,
                settings.consumer,
                [settings.topics.ground_truth],
            ),
            model=GroundTruth,
            handler=on_truth,
            producer=producer,
            topics=settings.topics,
            service_name=settings.service.service_name,
            settings=settings.consumer,
            tracer=tracer,
        )
        monitor = Monitor(store.monitor, m)
        failures: dict[str, int] = {}
        retention: dict[str, Any] = {}

        async def purge() -> None:
            content, reviews = await store.purge()
            retention.update(
                at=utcnow().isoformat(),
                content_deleted=content,
                reviews_anonymised=reviews,
            )
            metrics.purged("content_events", content)
            metrics.purged("audit_reviews", reviews)
            _log.info("retention_applied", **retention)

        async def prepare() -> None:
            return None

        async def close() -> None:
            await consumer.stop()
            await producer.stop()
            await store.close()

        return WorkerRuntime(
            consumer=consumer,
            checks={"database": store.ping},
            prepare=prepare,
            close=close,
            status=lambda: {
                "monitor": monitor.last_run,
                "retention": dict(retention) or None,
                "job_failures": dict(failures),
            },
            background=[
                every(m.interval_s, "monitor", monitor.run_once, failures),
                every(m.retention_interval_s, "retention", purge, failures),
            ],
        )

    return create_worker_app(
        settings.service,
        setup,
        tracer_provider=tracer_provider,
        exit_on_crash=exit_on_crash,
    )
