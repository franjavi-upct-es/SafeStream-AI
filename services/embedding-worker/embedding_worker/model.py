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
   exist yet. The decisions follower covers every verdict after that.

Upserts are idempotent (point id = content_id), so a replay is harmless.
"""

import asyncio
from typing import Protocol

from safestream_common.consumer import PermanentError
from safestream_common.inference import Predict, Prediction
from safestream_common.schemas import ContentEvent, Decision
from safestream_ml.inference.embedding_predictor import TextEmbedder
from safestream_vectors.store import VectorStore


class DecisionLookup(Protocol):
    async def find(self, idempotency_key: str) -> Decision | None: ...


def embedding_predict(
    embedder: TextEmbedder,
    store: VectorStore,
    decisions: DecisionLookup,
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
        return Prediction(neighbours=neighbours)

    return predict
