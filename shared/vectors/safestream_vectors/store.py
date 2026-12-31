# shared/vectors/safestream_vectors/store.py
"""The `moderated_content_embeddings` collection (ARCHITECTURE.md section 7).

One point per content item: the point id is the `content_id`, so a new
revision replaces the previous vector. The payload never contains the text
itself, only what search and the decision policy filter on:

    content_id, idempotency_key, source, content_type, created_at,
    decision ("pending" until content.decisions says otherwise), category,
    policy_version, model_version, decision_event_id, reviewed, review_action

`decision` is the verdict in force: the machine verdict, replaced by a human
reviewer's `final_decision` when one overturns it (content.audit). Once a
point is reviewed (confirmed or overturned) a redelivered machine verdict no
longer changes it, so neighbours reflect human judgement (ADR-0018).

Points do not live for ever (ADR-0023): `expire` deletes the ones that are
too old, except sanctioned ones, which the semantic override compares new
items with.

Only embedding-worker writes (read-write key). Readers such as the
api-gateway connect with Qdrant's read-only key, so a bug there cannot
change the index.

Every query filters on `model_version`: vectors from different embedding
models live in different spaces and must never be compared.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from qdrant_client import AsyncQdrantClient, models

from safestream_common.config import QdrantSettings
from safestream_common.logging import get_logger
from safestream_common.schemas import (
    AuditEvent,
    ContentEvent,
    Decision,
    DecisionValue,
    Neighbour,
)

_log = get_logger(__name__)

PENDING = "pending"
StoredDecision = DecisionValue | Literal["pending"]
SANCTIONED: tuple[DecisionValue, ...] = ("block", "review_required")
_KEYWORD_FIELDS = (
    "idempotency_key",
    "decision_event_id",
    "source",
    "content_type",
    "decision",
    "category",
    "model_version",
)


class CollectionMismatch(RuntimeError):
    """The collection exists with another vector size or distance."""


@dataclass(frozen=True, slots=True)
class SearchHit:
    content_id: UUID
    similarity: float
    decision: StoredDecision
    category: str | None
    source: str
    content_type: str
    created_at: datetime
    policy_version: str | None


def create_client(settings: QdrantSettings) -> AsyncQdrantClient:
    return AsyncQdrantClient(
        url=settings.url,
        api_key=settings.api_key.get_secret_value(),
        timeout=int(settings.timeout_s),
        # The URL decides http/https; an API key over plain HTTP is only
        # acceptable on the private Compose network (ARCHITECTURE.md section 10).
        https=settings.url.startswith("https://"),
        check_compatibility=False,
    )


def _similarity(score: float) -> float:
    # Normalised vectors can score a hair above 1.0 through rounding.
    return round(min(1.0, max(-1.0, score)), 6)


def _same_model(model_version: str) -> models.FieldCondition:
    return models.FieldCondition(
        key="model_version", match=models.MatchValue(value=model_version)
    )


class VectorStore:
    def __init__(self, client: AsyncQdrantClient, collection: str) -> None:
        self._client = client
        self.collection = collection

    # -- lifecycle (writer) ----------------------------------------------------------

    async def ensure_collection(self, dimension: int) -> bool:
        """Create the collection and its payload indexes if missing.

        Returns whether it was created. Raises `CollectionMismatch` if it
        exists with an incompatible vector configuration: switching to a
        model with another dimension needs a new collection (a re-index).
        """
        created = False
        if not await self._client.collection_exists(self.collection):
            try:
                await self._client.create_collection(
                    self.collection,
                    vectors_config=models.VectorParams(
                        size=dimension, distance=models.Distance.COSINE
                    ),
                )
                created = True
            except Exception:
                # Another replica may have won the race; verify below.
                if not await self._client.collection_exists(self.collection):
                    raise
        info = await self._client.get_collection(self.collection)
        vectors = info.config.params.vectors
        if not isinstance(vectors, models.VectorParams) or (
            vectors.size != dimension
            or vectors.distance != models.Distance.COSINE
        ):
            raise CollectionMismatch(
                f"collection {self.collection!r} has vectors {vectors!r}; "
                f"this model needs size={dimension}, distance=Cosine. "
                "Re-index into a new collection (QDRANT_COLLECTION)."
            )
        for name in _KEYWORD_FIELDS:
            await self._client.create_payload_index(
                self.collection,
                name,
                field_schema=models.PayloadSchemaType.KEYWORD,
            )
        await self._client.create_payload_index(
            self.collection,
            "created_at",
            field_schema=models.PayloadSchemaType.DATETIME,
        )
        _log.info(
            "vector_collection_ready",
            collection=self.collection,
            dimension=dimension,
            created=created,
        )
        return created

    async def reachable(self) -> bool:
        """The server answers this key (works with the read-only key)."""
        try:
            await self._client.get_collections()
        except Exception:
            return False
        return True

    async def ping(self) -> bool:
        """Readiness: the server answers and the collection exists."""
        try:
            return bool(await self._client.collection_exists(self.collection))
        except Exception:
            return False

    async def close(self) -> None:
        await self._client.close()

    # -- writes (embedding-worker only) -------------------------------------------------

    async def upsert(
        self,
        event: ContentEvent,
        vector: list[float],
        *,
        model_version: str,
        decision: Decision | None,
    ) -> None:
        payload: dict[str, Any] = {
            "content_id": str(event.content_id),
            "idempotency_key": event.idempotency_key,
            "source": event.source,
            "content_type": event.content_type,
            "created_at": event.occurred_at.isoformat(),
            "model_version": model_version,
            **self._decision_payload(decision),
        }
        await self._client.upsert(
            self.collection,
            points=[
                models.PointStruct(
                    id=str(event.content_id), vector=vector, payload=payload
                )
            ],
            wait=True,
        )

    @staticmethod
    def _decision_payload(decision: Decision | None) -> dict[str, Any]:
        if decision is None:
            return {
                "decision": PENDING,
                "category": None,
                "policy_version": None,
                "decision_event_id": None,
                "reviewed": False,
                "review_action": None,
            }
        return {
            "decision": decision.decision,
            "category": decision.category,
            "policy_version": decision.policy_version,
            "decision_event_id": str(decision.event_id),
            "reviewed": False,
            "review_action": None,
        }

    async def set_decision(self, decision: Decision) -> None:
        """Record a verdict on its point; a no-op when the point holds
        another revision or does not exist (yet)."""
        await self._client.set_payload(
            self.collection,
            payload=self._decision_payload(decision),
            points=models.Filter(
                must=[
                    models.HasIdCondition(has_id=[str(decision.content_id)]),
                    models.FieldCondition(
                        key="idempotency_key",
                        match=models.MatchValue(value=decision.idempotency_key),
                    ),
                ],
                # A human review is final: a redelivered verdict never undoes it.
                must_not=[
                    models.FieldCondition(
                        key="reviewed", match=models.MatchValue(value=True)
                    )
                ],
            ),
            wait=True,
        )

    async def apply_review(self, review: AuditEvent) -> None:
        """Record a human review on the point of the decision it reviews.

        `overturn` replaces the verdict in force; `confirm` marks it reviewed;
        `escalate` only notes the action. A no-op when the point holds
        another decision (another revision) or does not exist.
        """
        await self.apply_outcome(
            content_id=review.content_id,
            decision_event_id=review.decision_event_id,
            action=review.action,
            final_decision=review.final_decision,
        )

    async def apply_outcome(
        self,
        *,
        content_id: UUID,
        decision_event_id: UUID,
        action: str,
        final_decision: str | None,
    ) -> None:
        payload: dict[str, Any] = {"review_action": action}
        if action in ("confirm", "overturn"):
            payload["reviewed"] = True
        if action == "overturn":
            payload["decision"] = final_decision
        await self._client.set_payload(
            self.collection,
            payload=payload,
            points=models.Filter(
                must=[
                    models.HasIdCondition(has_id=[str(content_id)]),
                    models.FieldCondition(
                        key="decision_event_id",
                        match=models.MatchValue(value=str(decision_event_id)),
                    ),
                ]
            ),
            wait=True,
        )

    async def expire(self, older_than: datetime) -> int:
        """Delete points created before `older_than`, unless sanctioned.

        "Sanctioned" is the verdict in force, so an item a reviewer allowed
        goes, and one a reviewer blocked stays. Points still `pending` go
        too: their text is gone, nobody will judge them any more. Returns
        how many were deleted; running it again deletes nothing new.
        """
        expired = models.Filter(
            must=[
                models.FieldCondition(
                    key="created_at", range=models.DatetimeRange(lt=older_than)
                )
            ],
            must_not=[
                models.FieldCondition(
                    key="decision",
                    match=models.MatchAny(any=[str(d) for d in SANCTIONED]),
                )
            ],
        )
        found = await self._client.count(
            self.collection, count_filter=expired, exact=True
        )
        if found.count:
            await self._client.delete(
                self.collection,
                points_selector=models.FilterSelector(filter=expired),
                wait=True,
            )
        return found.count

    # -- reads ---------------------------------------------------------------------------

    async def neighbours(
        self,
        vector: list[float],
        *,
        exclude: UUID,
        model_version: str,
        limit: int,
        min_similarity: float,
    ) -> list[Neighbour]:
        """Most similar already-sanctioned items (input to the semantic
        override in the decision policy)."""
        response = await self._client.query_points(
            self.collection,
            query=vector,
            query_filter=models.Filter(
                must=[
                    _same_model(model_version),
                    models.FieldCondition(
                        key="decision",
                        match=models.MatchAny(any=[str(d) for d in SANCTIONED]),
                    ),
                ],
                must_not=[
                    models.HasIdCondition(has_id=[str(exclude)]),
                    models.IsEmptyCondition(
                        is_empty=models.PayloadField(key="category")
                    ),
                ],
            ),
            limit=limit,
            score_threshold=min_similarity,
            with_payload=["decision", "category"],
        )
        return [
            Neighbour(
                content_id=UUID(str(point.id)),
                similarity=_similarity(point.score),
                category=(point.payload or {})["category"],
                decision=(point.payload or {})["decision"],
            )
            for point in response.points
        ]

    async def search(
        self,
        vector: list[float],
        *,
        model_version: str,
        limit: int,
        decision: StoredDecision | None = None,
        source: str | None = None,
        min_similarity: float | None = None,
    ) -> list[SearchHit]:
        must: list[models.Condition] = [_same_model(model_version)]
        if decision is not None:
            must.append(
                models.FieldCondition(
                    key="decision", match=models.MatchValue(value=decision)
                )
            )
        if source is not None:
            must.append(
                models.FieldCondition(
                    key="source", match=models.MatchValue(value=source)
                )
            )
        response = await self._client.query_points(
            self.collection,
            query=vector,
            query_filter=models.Filter(must=must),
            limit=limit,
            score_threshold=min_similarity,
            with_payload=True,
        )
        hits: list[SearchHit] = []
        for point in response.points:
            payload = point.payload or {}
            hits.append(
                SearchHit(
                    content_id=UUID(str(point.id)),
                    similarity=_similarity(point.score),
                    decision=payload["decision"],
                    category=payload.get("category"),
                    source=payload["source"],
                    content_type=payload["content_type"],
                    created_at=datetime.fromisoformat(payload["created_at"]),
                    policy_version=payload.get("policy_version"),
                )
            )
        return hits
