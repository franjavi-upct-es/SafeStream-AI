# ml/safestream_ml/inference/nlp_predictor.py
"""Text moderation predictor over any Hugging Face sequence classifier."""

from collections.abc import Sequence
from typing import Any

import torch
from transformers import AutoModelForSequenceClassification, AutoTokenizer

from safestream_ml.config import ModelSpec
from safestream_ml.inference.labels import (
    category_index,
    probabilities,
    to_scores,
)
from safestream_ml.loading import resolve, route_library_logs_to_root


class TextClassifier:
    """Batch text -> {category: probability}. Thread-safe for inference."""

    def __init__(self, spec: ModelSpec, tokenizer: Any, model: Any) -> None:
        self.spec = spec
        self._tokenizer = tokenizer
        self._model = model.eval()
        self._pairs = category_index(dict(model.config.id2label), spec)

    @classmethod
    def load(cls, spec: ModelSpec) -> "TextClassifier":
        """Blocking: may download weights. Call from a worker thread."""
        route_library_logs_to_root()
        source = resolve(spec)
        tokenizer = AutoTokenizer.from_pretrained(
            source.name_or_path, **source.kwargs()
        )
        model = AutoModelForSequenceClassification.from_pretrained(
            source.name_or_path, **source.kwargs()
        )
        return cls(spec, tokenizer, model)

    def warm_up(self) -> None:
        """One throwaway inference: the first call pays torch's lazy
        initialisation (hundreds of ms), so do it before taking traffic."""
        self.predict(["warm-up"])

    @property
    def categories(self) -> list[str]:
        return [category for _, category in self._pairs]

    def predict(self, texts: Sequence[str]) -> list[dict[str, float]]:
        if not texts:
            return []
        encoded = self._tokenizer(
            list(texts),
            truncation=True,
            max_length=self.spec.max_length,
            padding=True,
            return_tensors="pt",
        )
        with torch.inference_mode():
            logits = self._model(**encoded).logits
        return to_scores(probabilities(logits, self.spec), self._pairs)
