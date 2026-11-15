# ml/safestream_ml/inference/cv_predictor.py
"""Image moderation predictor over any Highing Face image classifier."""

import io
from collections.abc import Sequence
from typing import Any

import torch
from PIL import Image, UnidentifiedImageError
from transformers import AutoImageProcessor, AutoModelForImageClassification

from safestream_ml.config import ModelSpec
from safestream_ml.inference.labels import (
    category_index,
    probabilities,
    to_scores,
)
from safestream_ml.loading import resolve, route_library_logs_to_root

# Refuse decompression bombs before decoding pixels (~40 MP, e.g. 8000x5000).
DEFAULT_MAX_PIXELS = 40_000_000


class InvalidImage(ValueError):
    """The bytes are not a decodable image within limits."""


def decode_image(
    data: bytes, *, max_pixels: int = DEFAULT_MAX_PIXELS
) -> Image.Image:
    """Bytes -> RGB image, rejecting corrupt or oversized inputs."""
    try:
        with Image.open(io.BytesIO(data)) as probe:
            width, height = probe.size
            if width * height > max_pixels:
                raise InvalidImage(
                    f"{width}x{height} exceeds {max_pixels} pixels"
                )
            probe.verify()  # structural check without decoding everything
        with Image.open(io.BytesIO(data)) as image:
            image.load()
            rgb: Image.Image = image.convert("RGB")
            return rgb
    except InvalidImage:
        raise
    except (UnidentifiedImageError, OSError, SyntaxError, ValueError) as exc:
        raise InvalidImage(f"undecodable image: {exc}") from exc


class ImageClassifier:
    """Batch images -> {category: probability}. Thread-safe for inference."""

    def __init__(self, spec: ModelSpec, processor: Any, model: Any) -> None:
        self.spec = spec
        self._processor = processor
        self._model = model.eval()
        self._pairs = category_index(dict(model.config.id2label), spec)

    @classmethod
    def load(cls, spec: ModelSpec) -> "ImageClassifier":
        """Blocking: may download weights. Call from a worker thread."""
        route_library_logs_to_root()
        source = resolve(spec)
        processor = AutoImageProcessor.from_pretrained(
            source.name_or_path, **source.kwargs()
        )
        model = AutoModelForImageClassification.from_pretrained(
            source.name_or_path, **source.kwargs()
        )
        return cls(spec, processor, model)

    def warm_up(self) -> None:
        """One throwaway inference before taking traffic (see TextClassifier)."""
        self.predict([Image.new("RGB", (64, 64))])

    @property
    def categories(self) -> list[str]:
        return [category for _, category in self._pairs]

    def predict(self, images: Sequence[Image.Image]) -> list[dict[str, float]]:
        if not images:
            return []
        inputs = self._processor(images=list(images), return_tensors="pt")
        with torch.inference_mode():
            logits = self._model(**inputs).logits
        return to_scores(probabilities(logits, self.spec), self._pairs)
