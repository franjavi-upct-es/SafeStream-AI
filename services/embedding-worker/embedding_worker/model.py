# services/embedding-worker/embedding_worker/model.py
"""Adapter: content event -> embedding -> neighbours + Qdrant upsert.

Order matters (ADR-0016):

1. embed the text;
2. look up the most similar already-sanctioned items (the neighbours that go
   into the result, so the decision engine can apply the semantic override);
3. upsert this item's point, carrying its decision if one is already stored
   (it can be when the decision timed out before this result);
4. if it was stored as pending, check the decision once more: a verdict that
   landed between steps 3 and 4 may have tried to update a point that did not
   exist yet. The decisions follower covers every verdict after that;
5. if a decision was stored, apply the human reviews it already has. The
   follower drops a review whose point does not exist yet, and a replayed
   upsert overwrites one that was applied.

Upserts are idempotent (point id = content_id), so a replay is harmless.
"""

import asyncio
from typing import Protocol
from uuid import UUID

from safestream_common.consumer import PermanentError
from safestream_common.inference import Predict, Prediction
from safestream_common.schemas import ContentEvent, Decision
from safestream_db.audit import ReviewOutcome
from safestream_ml.inference.embedding_predictor import TextEmbedder
from safestream_vectors.store import VectorStore


class DecisionLookup(Protocol):
    async def find(self, idempotency_key: str) -> Decision | None: ...


class ReviewLookup(Protocol):
    async def of(self, decision_event_id: UUID) -> list[ReviewOutcome]: ...


def embedding_predict(
    embedder: TextEmbedder,
    store: VectorStore,
    decisions: DecisionLookup,
    reviews: ReviewLookup,
    *,
    model_version: str,
    neighbours_limit: int,
    min_similarity: float,
) -> Predict:
    async def predict(event: ContentEvent) -> Prediction:
        text = event.payload.text
        if (
            text is None
        ):  # pragma: no cover - the content_event schema forbids it
            raise PermanentError(
                "missing_text", "text event without payload.text"
            )
        [vector] = await asyncio.to_thread(embedder.embed, [text])
        neighbours = await store.neighbours(
            vector,
            exclude=event.content_id,
            model_version=model_version,
            limit=neighbours_limit,
            min_similarity=min_similarity,
        )
        decision = await decisions.find(event.idempotency_key)
        await store.upsert(
            event, vector, model_version=model_version, decision=decision
        )
        if decision is None:
            decision = await decisions.find(event.idempotency_key)
            if decision is not None:
                await store.set_decision(decision)
        if decision is not None:
            for review in await reviews.of(decision.event_id):
                await store.apply_outcome(
                    content_id=event.content_id,
                    decision_event_id=decision.event_id,
                    action=review.action,
                    final_decision=review.final_decision,
                )
        return Prediction(neighbours=neighbours)

    return predict
