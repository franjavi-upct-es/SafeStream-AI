# services/api-gateway/api_gateway/services.py
"""Everything the gateway talks to, behind small interfaces.

`build_services(settings)` wires the real dependencies (PostgreSQL, Redis,
Kafka, Qdrant, MinIO, the internal worker endpoints); tests pass in-memory
ones (api_gateway.testing).
"""

import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Protocol
from uuid import UUID

import httpx
from aiokafka.errors import KafkaError

from api_gateway.auth import ClientLookup
from api_gateway.config import AppSettings
from api_gateway.embedding_client import EmbeddingClient
from api_gateway.explain_client import ExplainClient, RedisCache
from api_gateway.media import MediaStore, S3MediaStore
from api_gateway.ratelimit import RateLimiter
from safestream_common.fanout import Broker, RedisBroker
from safestream_common.kafka import ContractProducer, create_kafka_producer
from safestream_common.retry import retry_async
from safestream_common.schemas import AuditEvent
from safestream_common.worker_app import CONNECT_POLICY
from safestream_db.audit import (
    DecisionView,
    DecisionViews,
    Page,
    QueueFilter,
    ReviewRepository,
    StoredReview,
)
from safestream_db.clients import ApiClientRepository
from safestream_db.metrics import summary
from safestream_db.mlops import model_health
from safestream_db.results import create_engine
from safestream_vectors.store import (
    SearchHit,
    StoredDecision,
    VectorStore,
    create_client,
)


class Views(Protocol):
    async def latest_for_content(
        self, content_id: UUID
    ) -> DecisionView | None: ...

    async def by_event_id(self, event_id: UUID) -> DecisionView | None: ...

    async def queue(self, spec: QueueFilter) -> Page: ...


class Reviews(Protocol):
    async def add(
        self,
        review: AuditEvent,
        *,
        previous_review_id: UUID | None,
        before_commit: Callable[[], Awaitable[None]] | None = None,
    ) -> tuple[StoredReview, bool]: ...

    async def history(self, decision_event_id: UUID) -> list[StoredReview]: ...


class Search(Protocol):
    async def search(
        self,
        vector: list[float],
        *,
        model_version: str,
        limit: int,
        decision: StoredDecision | None = None,
        source: str | None = None,
        min_similarity: float | None = None,
    ) -> list[SearchHit]: ...

    async def ping(self) -> bool: ...

    async def reachable(self) -> bool: ...

    async def close(self) -> None: ...


class Embedder(Protocol):
    async def embed(self, text: str) -> Any: ...

    async def ready(self) -> bool: ...

    async def close(self) -> None: ...


class Explainer(Protocol):
    async def explain(
        self, text: str, *, category: str | None, model_version: str
    ) -> dict[str, Any]: ...

    async def close(self) -> None: ...


Summary = Callable[[int], Awaitable[dict[str, Any]]]


@dataclass
class Services:
    clients: ClientLookup
    limiter: RateLimiter
    views: Views
    reviews: Reviews
    producer: ContractProducer
    broker: Broker
    store: Search
    embedder: Embedder
    explainer: Explainer
    media: MediaStore
    metrics: Summary
    models: Summary
    database_ping: Callable[[], Awaitable[bool]]
    closers: list[Callable[[], Awaitable[Any]]] = field(default_factory=list)

    async def close(self) -> None:
        for closer in reversed(self.closers):
            with contextlib.suppress(Exception):
                await closer()


async def build_services(settings: AppSettings, tracer: Any) -> Services:
    engine = create_engine(settings.database)

    async def database_ping() -> bool:
        from sqlalchemy import text

        try:
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
        except Exception:
            return False
        return True

    broker = RedisBroker.from_settings(settings.redis)
    producer = ContractProducer(
        create_kafka_producer(settings.kafka), tracer=tracer
    )
    await retry_async(
        "kafka producer connect",
        producer.start,
        policy=CONNECT_POLICY,
        retry_on=(KafkaError, OSError),
    )
    store = VectorStore(
        create_client(settings.qdrant), settings.qdrant.collection
    )
    embedder = EmbeddingClient(
        httpx.AsyncClient(
            base_url=settings.embedding.url,
            timeout=settings.embedding.timeout_s,
        ),
        settings.embedding.token.get_secret_value(),
    )
    explainer = ExplainClient(
        httpx.AsyncClient(
            base_url=settings.explain.url, timeout=settings.explain.timeout_s
        ),
        settings.explain.token.get_secret_value(),
        cache=RedisCache(broker.client, settings.redis.channel_prefix),
        cache_ttl_s=settings.gateway.explanation_cache_ttl_s,
    )

    async def metrics(window_minutes: int) -> dict[str, Any]:
        return await summary(engine, window_minutes=window_minutes)

    async def models(window_minutes: int) -> dict[str, Any]:
        return await model_health(engine, window_minutes=window_minutes)

    return Services(
        clients=ApiClientRepository(engine),
        limiter=RateLimiter(
            broker.client,
            prefix=settings.redis.channel_prefix,
            fail_open=settings.gateway.rate_limit_fail_open,
        ),
        views=DecisionViews(engine),
        reviews=ReviewRepository(engine),
        producer=producer,
        broker=broker,
        store=store,
        embedder=embedder,
        explainer=explainer,
        media=S3MediaStore.from_settings(
            settings.storage, max_bytes=settings.gateway.media_max_bytes
        ),
        metrics=metrics,
        models=models,
        database_ping=database_ping,
        closers=[
            engine.dispose,
            broker.close,
            producer.stop,
            store.close,
            embedder.close,
            explainer.close,
        ],
    )
