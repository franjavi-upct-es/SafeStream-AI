# services/decision-engine/decision_engine/app.py
"""Assemble the decision engine: settings -> runtime -> FastAPI probes.

GET /healthz   liveness
GET /readyz    policy registered, consumer polling, database, decisions topic
GET /status    decision counters, policy version and hash, fan-out
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Protocol

from aiokafka.errors import KafkaError
from fastapi import FastAPI
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import Tracer
from sqlalchemy.exc import DBAPIError

from decision_engine.config import AppSettings
from decision_engine.engine import (
    ContentStore,
    DecisionEngine,
    DecisionStore,
    PendingStore,
    ResultLookup,
)
from decision_engine.policy import load_policy
from safestream_common.consumer import ConsumerBackend, create_kafka_consumer
from safestream_common.fanout import DECISIONS, Broker, RedisBroker
from safestream_common.kafka import (
    ContractProducer,
    ProducerBackend,
    create_kafka_producer,
)
from safestream_common.logging import get_logger
from safestream_common.redaction import PatternRedactor
from safestream_common.retry import retry_async
from safestream_common.schemas import ContentEvent, Contract, ModelResult
from safestream_common.worker_app import (
    CONNECT_POLICY,
    WorkerRuntime,
    create_worker_app,
    start_consumer,
)
from safestream_db.content import ContentRepository
from safestream_db.decisions import (
    DecisionRepository,
    PendingRepository,
    PolicyRepository,
)
from safestream_db.results import PostgresResultRepository, create_engine

_log = get_logger(__name__)


class PolicyRegistry(Protocol):
    async def register(
        self, version: str, content_sha256: str, policy: dict[str, Any]
    ) -> tuple[Any, bool]: ...


@dataclass
class Stores:
    decisions: DecisionStore
    pending: PendingStore
    results: ResultLookup
    content: ContentStore
    policies: PolicyRegistry
    ping: Callable[[], Awaitable[bool]]
    close: Callable[[], Awaitable[None]]


def postgres_stores(settings: AppSettings) -> Stores:
    engine = create_engine(settings.database)
    results = PostgresResultRepository(engine)
    return Stores(
        decisions=DecisionRepository(engine),
        pending=PendingRepository(engine),
        results=results,
        content=ContentRepository(engine),
        policies=PolicyRepository(engine),
        ping=results.ping,
        close=engine.dispose,
    )


def create_app(
    settings: AppSettings,
    *,
    producer_backend: ProducerBackend | None = None,
    consumer_backend: ConsumerBackend | None = None,
    stores: Stores | None = None,
    broker: Broker | None = None,
    tracer_provider: TracerProvider | None = None,
    exit_on_crash: bool = False,
) -> FastAPI:
    """Production passes only settings; tests inject the I/O edges."""
    policy = load_policy(settings.engine.policy_path)
    policy_sha256 = policy.content_sha256()
    topics = settings.topics

    async def setup(tracer: Tracer) -> WorkerRuntime:
        store = stores or postgres_stores(settings)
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
        fanout: Broker | None = broker
        if fanout is None and settings.engine.fanout_enabled:
            assert settings.redis is not None, "fan-out needs REDIS_*"
            fanout = RedisBroker.from_settings(settings.redis)
        channel = (
            settings.redis.channel(DECISIONS)
            if settings.redis is not None
            else f"safestream:{DECISIONS}"
        )
        engine = DecisionEngine(
            policy=policy,
            content=store.content,
            redactor=(
                PatternRedactor() if settings.engine.redact_pii else None
            ),
            broker=fanout,
            decisions_channel=channel,
            decisions=store.decisions,
            pending=store.pending,
            results=store.results,
            producer=producer,
            topics=topics,
            tracer=tracer,
            lease=timedelta(seconds=settings.engine.lease_s),
            sweep_batch=settings.engine.sweep_batch,
            sweep_interval_s=settings.engine.sweep_interval_s,
        )
        inputs: dict[str, type[Contract]] = {
            topics.raw: ContentEvent,
            topics.nlp_results: ModelResult,
            topics.cv_results: ModelResult,
            topics.embedding_results: ModelResult,
        }
        consumer = await start_consumer(
            consumer_backend
            or create_kafka_consumer(
                settings.kafka, settings.consumer, list(inputs)
            ),
            model=inputs,
            handler=engine.handle,
            producer=producer,
            topics=topics,
            service_name=settings.service.service_name,
            settings=settings.consumer,
            tracer=tracer,
        )
        registered: dict[str, bool] = {}

        async def prepare() -> None:
            # Connection errors are retried; PolicyConflict is not: a reused
            # version with new content must stop the engine rather than
            # produce decisions nobody can audit.
            _, created = await retry_async(
                "policy register",
                lambda: store.policies.register(
                    policy.version,
                    policy_sha256,
                    policy.model_dump(mode="json"),
                ),
                policy=CONNECT_POLICY,
                retry_on=(OSError, DBAPIError),
            )
            registered["ok"] = True
            _log.info(
                "policy_registered",
                version=policy.version,
                sha256=policy_sha256,
                created=created,
            )

        async def policy_ready() -> bool:
            return registered.get("ok", False)

        async def decisions_topic_ready() -> bool:
            return await producer.topic_ready(topics.decisions)

        async def close() -> None:
            await consumer.stop()
            await producer.stop()
            await store.close()
            if fanout is not None:
                await fanout.close()

        return WorkerRuntime(
            consumer=consumer,
            checks={
                "policy": policy_ready,
                "database": store.ping,
                "decisions_topic": decisions_topic_ready,
            },
            prepare=prepare,
            close=close,
            status=lambda: {
                "policy": {"version": policy.version, "sha256": policy_sha256},
                "engine": engine.stats.as_dict(),
            },
            background=[engine.run_sweeper],
        )

    return create_worker_app(
        settings.service,
        setup,
        tracer_provider=tracer_provider,
        exit_on_crash=exit_on_crash,
    )
