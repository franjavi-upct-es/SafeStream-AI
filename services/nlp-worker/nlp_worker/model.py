# services/nlp-worker/nlp_worker/model.py
"""Adapter: content event -> text classifier -> Prediction.

Inference runs in a worker thread (torch releases the GIL), so the event loop
keeps serving probes and Kafka heartbeats during a slow batch.
"""

import asyncio

from safestream_common.consumer import PermanentError
from safestream_common.inference import Predict, Prediction
from safestream_common.schemas import ContentEvent
from safestream_ml.config import ModelSpec
from safestream_ml.inference.nlp_predictor import TextClassifier


def text_predict(classifier: TextClassifier) -> Predict:
    async def predict(event: ContentEvent) -> Prediction:
        text = event.payload.text
        if (
            text is None
        ):  # pragma: no cover - the content_event schema forbids it
            raise PermanentError(
                "missing_text", "text event without payload.text"
            )
        [scores] = await asyncio.to_thread(classifier.predict, [text])
        return Prediction(scores=scores)

    return predict


async def load_classifier(spec: ModelSpec) -> TextClassifier:
    classifier = await asyncio.to_thread(TextClassifier.load, spec)
    await asyncio.to_thread(classifier.warm_up)
    return classifier


async def load_text_predict(spec: ModelSpec) -> Predict:
    return text_predict(await load_classifier(spec))
