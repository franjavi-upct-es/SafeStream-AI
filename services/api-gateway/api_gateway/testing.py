# services/api-gateway/api_gateway/testing.py
"""In-memory services for unit tests of the gateway (never used at runtime).

`InMemoryAudit` mirrors safestream_db.audit: append-only reviews with
linear history (a review must follow the latest one), the same review states
and the same effective verdict.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from api_gateway.embedding_client import Embedding, EmbeddingUnavailable
from api_gateway.explain_client import ExplainUnavailable
from api_gateway.media import Media, MediaNotFound
from safestream_common.schemas import AuditEvent, Decision, ModelRef
from safestream_db.audit import (
    DecisionView,
    LatestReview,
    Page,
    QueueFilter,
    ReviewConflict,
    StoredReview,
    UnknownDecision,
)
from safestream_db.clients import ApiClientRecord


class InMemoryClients:
    def __init__(self) -> None:
        self.rows: dict[str, ApiClientRecord] = {}
        self.lookups = 0

    def add(self, record: ApiClientRecord) -> None:
        self.rows[record.key_sha256] = record

    async def find_by_hash(self, key_sha256: str) -> ApiClientRecord | None:
        self.lookups += 1
        return self.rows.get(key_sha256)


@dataclass
class _Item:
    decision: Decision
    content_type: str
    source: str | None
    text: str | None
    media_ref: str | None
    occurred_at: datetime | None


@dataclass
class InMemoryAudit:
    items: dict[UUID, _Item] = field(default_factory=dict)
    reviews: dict[UUID, list[StoredReview]] = field(default_factory=dict)
    fail_add: bool = False

    def add_decision(
        self,
        decision: Decision,
        *,
        content_type: str = "text",
        source: str | None = "api",
        text: str | None = "some text",
        media_ref: str | None = None,
    ) -> None:
        self.items[decision.event_id] = _Item(
            decision, content_type, source, text, media_ref, decision.decided_at
        )

    def _view(self, item: _Item) -> DecisionView:
        history = self.reviews.get(item.decision.event_id, [])
        latest = history[-1] if history else None
        overturns = [r for r in history if r.event.action == "overturn"]
        effective = (
            overturns[-1].event.final_decision
            if overturns
            else item.decision.decision
        )
        return DecisionView(
            decision=item.decision,
            content_type=item.content_type,
            source=item.source,
            text=item.text,
            media_ref=item.media_ref,
            occurred_at=item.occurred_at,
            review=(
                LatestReview(
                    event_id=latest.event.event_id,
                    action=latest.event.action,
                    final_decision=latest.event.final_decision,
                    reviewer_role=latest.event.reviewer.role,
                    occurred_at=latest.event.occurred_at,
                )
                if latest is not None
                else None
            ),
            effective_decision=effective or item.decision.decision,
        )

    async def latest_for_content(self, content_id: UUID) -> DecisionView | None:
        matching = [
            i
            for i in self.items.values()
            if i.decision.content_id == content_id
        ]
        if not matching:
            return None
        newest = max(
            matching,
            key=lambda i: (i.decision.decided_at, str(i.decision.event_id)),
        )
        return self._view(newest)

    async def by_event_id(self, event_id: UUID) -> DecisionView | None:
        item = self.items.get(event_id)
        return self._view(item) if item is not None else None

    async def queue(self, spec: QueueFilter) -> Page:
        views = [self._view(i) for i in self.items.values()]
        views = [
            v
            for v in views
            if (not spec.decisions or v.decision.decision in spec.decisions)
            and (not spec.states or v.review_state in spec.states)
            and (
                spec.content_type is None or v.content_type == spec.content_type
            )
        ]

        def key(v: DecisionView) -> tuple[datetime, str]:
            return (v.decision.decided_at, str(v.decision.event_id))

        views.sort(key=key, reverse=not spec.oldest_first)
        if spec.after is not None:
            after = (spec.after[0], str(spec.after[1]))
            views = [
                v
                for v in views
                if (key(v) > after if spec.oldest_first else key(v) < after)
            ]
        items = views[: spec.limit]
        more = len(views) > spec.limit
        return Page(
            items=items,
            next_cursor=(
                (items[-1].decision.decided_at, items[-1].decision.event_id)
                if more and items
                else None
            ),
        )

    async def add(
        self,
        review: AuditEvent,
        *,
        previous_review_id: UUID | None,
        before_commit: Callable[[], Awaitable[None]] | None = None,
    ) -> tuple[StoredReview, bool]:
        history = self.reviews.setdefault(review.decision_event_id, [])
        for existing in history:
            if existing.event.event_id == review.event_id:
                return existing, False
        if review.decision_event_id not in self.items:
            raise UnknownDecision(str(review.decision_event_id))
        latest = history[-1].event.event_id if history else None
        if previous_review_id != latest:
            raise ReviewConflict("stale")
        if self.fail_add:
            raise ConnectionError("database unavailable")
        if before_commit is not None:
            await before_commit()
        stored = StoredReview(
            event=review,
            previous_review_id=previous_review_id,
            created_at=review.occurred_at,
        )
        history.append(stored)
        return stored, True

    async def history(self, decision_event_id: UUID) -> list[StoredReview]:
        return list(self.reviews.get(decision_event_id, []))


class FakeEmbedder:
    def __init__(self, vectors: dict[str, list[float]] | None = None) -> None:
        self.vectors = vectors or {}
        self.down = False
        self.model = ModelRef(name="mini", version="v1")

    async def embed(self, text: str) -> Embedding:
        if self.down or text not in self.vectors:
            raise EmbeddingUnavailable("down")
        return Embedding(model=self.model, vector=self.vectors[text])

    async def ready(self) -> bool:
        return not self.down

    async def close(self) -> None:
        return None


class FakeExplainer:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str | None, str]] = []
        self.down = False

    async def explain(
        self, text: str, *, category: str | None, model_version: str
    ) -> dict[str, Any]:
        if self.down:
            raise ExplainUnavailable("down")
        self.calls.append((text, category, model_version))
        words = text.split()
        spans, offset = [], 0
        for i, word in enumerate(words):
            start = text.index(word, offset)
            offset = start + len(word)
            spans.append({"start": start, "end": offset, "weight": 0.1 * i})
        return {
            "model": {"name": "nlp", "version": model_version},
            "category": category or "toxic",
            "score": 0.9,
            "spans": spans,
            "truncated": False,
        }

    async def close(self) -> None:
        return None


class InMemoryMedia:
    bucket = "raw-media"

    def __init__(self) -> None:
        self.objects: dict[str, tuple[bytes, str]] = {}
        self.down = False

    async def put(self, key: str, data: bytes, *, content_type: str) -> str:
        if self.down:
            from api_gateway.media import MediaUnavailable

            raise MediaUnavailable("down")
        self.objects[key] = (data, content_type)
        return f"s3://{self.bucket}/{key}"

    async def read(self, media_ref: str) -> Media:
        prefix = f"s3://{self.bucket}/"
        if (
            not media_ref.startswith(prefix)
            or media_ref[len(prefix) :] not in self.objects
        ):
            raise MediaNotFound(media_ref)
        data, content_type = self.objects[media_ref[len(prefix) :]]
        return Media(data=data, content_type=content_type)


# -- a complete in-memory gateway ---------------------------------------------------


def make_settings(**gateway: Any) -> Any:
    """AppSettings for tests; nothing in them is ever dialled."""
    from pydantic import SecretStr

    from api_gateway.config import (
        AppSettings,
        EmbeddingServiceSettings,
        ExplainServiceSettings,
        GatewaySettings,
    )
    from safestream_common.config import (
        KafkaSettings,
        ObjectStorageSettings,
        QdrantSettings,
        RedisSettings,
        ServiceSettings,
        TopicSettings,
    )
    from safestream_db.settings import DatabaseSettings

    return AppSettings(
        service=ServiceSettings(service_name="api-gateway"),
        gateway=GatewaySettings(
            http_port=8000,
            allowed_origins=("http://ui.test",),
            **gateway,
        ),
        embedding=EmbeddingServiceSettings(
            url="http://embedding-worker:8080", token=SecretStr("e" * 32)
        ),
        explain=ExplainServiceSettings(
            url="http://nlp-worker:8080", token=SecretStr("n" * 32)
        ),
        qdrant=QdrantSettings(
            url="http://unused:6333", api_key=SecretStr("ro")
        ),
        database=DatabaseSettings(
            host="unused",
            port=5432,
            db="x",
            user="x",
            password="x",  # type: ignore[arg-type]
        ),
        redis=RedisSettings(host="unused", port=6379, password=SecretStr("x")),
        kafka=KafkaSettings(
            bootstrap_servers="unused:9092", client_id="api-gateway"
        ),
        storage=ObjectStorageSettings(
            region="us-east-1",
            access_key_id=SecretStr("a"),
            secret_access_key=SecretStr("b"),
        ),
        topics=TopicSettings(),
    )


class Harness:
    """Every gateway dependency, in memory; `app()` builds the FastAPI app."""

    def __init__(self, **gateway: Any) -> None:
        import fakeredis
        from qdrant_client import AsyncQdrantClient

        from safestream_common.fanout import InMemoryBroker
        from safestream_common.testing import FakeProducerBackend
        from safestream_vectors.store import VectorStore

        self.settings = make_settings(**gateway)
        self.clients = InMemoryClients()
        self.audit = InMemoryAudit()
        self.embedder = FakeEmbedder()
        self.explainer = FakeExplainer()
        self.media = InMemoryMedia()
        self.broker = InMemoryBroker()
        self.backend = FakeProducerBackend()
        self.redis = fakeredis.FakeAsyncRedis(server=fakeredis.FakeServer())
        self.store = VectorStore(
            AsyncQdrantClient(location=":memory:"), "embeddings"
        )
        self.metrics_calls: list[int] = []
        self.database_up = True

    def key(
        self,
        name: str,
        scopes: set[str],
        role: str | None = None,
        *,
        rate_limit: int = 1_000,
        expires_at: datetime | None = None,
    ) -> str:
        from uuid import uuid4

        from api_gateway.auth import hash_key, new_key
        from safestream_common.schemas import utcnow

        key = new_key()
        self.clients.add(
            ApiClientRecord(
                id=uuid4(),
                name=name,
                key_sha256=hash_key(key),
                scopes=frozenset(scopes),
                role=role,
                rate_limit_per_minute=rate_limit,
                created_at=utcnow(),
                expires_at=expires_at,
                revoked_at=None,
            )
        )
        return key

    async def services(self, settings: Any, tracer: Any) -> Any:
        from api_gateway.ratelimit import RateLimiter
        from api_gateway.services import Services
        from safestream_common.kafka import ContractProducer

        producer = ContractProducer(self.backend, tracer=tracer)  # type: ignore[arg-type]
        await producer.start()

        async def metrics(window: int) -> dict[str, Any]:
            self.metrics_calls.append(window)
            return {"window_minutes": window, "decisions": {"total": 0}}

        async def models(window: int) -> dict[str, Any]:
            return {"reports": [], "models": [], "window": window}

        async def database_ping() -> bool:
            return self.database_up

        return Services(
            clients=self.clients,
            limiter=RateLimiter(
                self.redis,
                prefix="test",
                fail_open=settings.gateway.rate_limit_fail_open,
            ),
            views=self.audit,
            reviews=self.audit,
            producer=producer,
            broker=self.broker,
            store=self.store,
            embedder=self.embedder,
            explainer=self.explainer,
            media=self.media,
            metrics=metrics,
            models=models,
            database_ping=database_ping,
        )

    def app(self) -> Any:
        from opentelemetry.sdk.trace import TracerProvider

        from api_gateway.app import create_app

        return create_app(
            self.settings,
            services_factory=self.services,
            tracer_provider=TracerProvider(),
        )
