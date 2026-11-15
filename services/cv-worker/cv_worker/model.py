# services/cv-worker/cv_worker/model.py
"""Adapter: image event -> media bytes -> decoded image -> Prediction."""

import asyncio

from cv_worker.media import MediaReader
from safestream_common.consumer import PermanentError
from safestream_common.inference import Predict, Prediction
from safestream_common.schemas import ContentEvent
from safestream_ml.config import ModelSpec
from safestream_ml.inference.cv_predictor import (
    ImageClassifier,
    InvalidImage,
    decode_image,
)


def image_predict(
    classifier: ImageClassifier, media: MediaReader, *, max_pixels: int
) -> Predict:
    async def predict(event: ContentEvent) -> Prediction:
        ref = event.payload.media_ref
        if (
            ref is None
        ):  # pragma: no cover - the content_event schema forbids it
            raise PermanentError(
                "missing_media_ref", "image event without media_ref"
            )
        data = await media.read(ref)
        try:
            image = await asyncio.to_thread(
                decode_image, data, max_pixels=max_pixels
            )
        except InvalidImage as exc:
            raise PermanentError("invalid_image", str(exc)) from exc
        [scores] = await asyncio.to_thread(classifier.predict, [image])
        return Prediction(scores=scores)

    return predict


async def load_image_predict(
    spec: ModelSpec, media: MediaReader, *, max_pixels: int
) -> Predict:
    classifier = await asyncio.to_thread(ImageClassifier.load, spec)
    await asyncio.to_thread(classifier.warm_up)
    return image_predict(classifier, media, max_pixels=max_pixels)
