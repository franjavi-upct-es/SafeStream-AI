# ml/safestream_ml/inference/nlp_predictor.py
"""Text moderation predictor over any Hugging Face sequence classifier."""

import re
from collections.abc import Sequence
from dataclasses import dataclass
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

_WORD = re.compile(r"\S+")


@dataclass(frozen=True, slots=True)
class Highlight:
    """A word of the input (character offsets) and how much it raised the
    explained category's score: positive = pushes towards the category."""

    start: int
    end: int
    weight: float


@dataclass(frozen=True, slots=True)
class Explanation:
    category: str
    score: float
    spans: list[Highlight]
    # Only the first `max_words` words are explained.
    truncated: bool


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

    def explain(
        self,
        text: str,
        *,
        category: str | None = None,
        max_words: int = 64,
        batch_size: int = 32,
    ) -> Explanation:
        """Word importance by occlusion (ADR-0019).

        Each word is removed in turn and the text re-scored; its weight is the
        drop in the explained category's probability. Model-agnostic and
        exact for what the model actually does, at the cost of one forward
        pass per word, so it runs on demand for a single item, never in the
        pipeline. `category` defaults to the highest-scoring one.
        """
        [scores] = self.predict([text])
        if category is None:
            category = max(scores, key=lambda c: (scores[c], c))
        elif category not in scores:
            raise ValueError(f"unknown category {category!r}")
        baseline = scores[category]
        words = list(_WORD.finditer(text))
        explained = words[:max_words]
        variants = [
            (text[: w.start()] + text[w.end() :]).strip() or "."
            for w in explained
        ]
        occluded: list[float] = []
        for start in range(0, len(variants), batch_size):
            batch = self.predict(variants[start : start + batch_size])
            occluded.extend(row[category] for row in batch)
        spans = [
            Highlight(
                start=w.start(), end=w.end(), weight=round(baseline - s, 6)
            )
            for w, s in zip(explained, occluded, strict=True)
        ]
        return Explanation(
            category=category,
            score=baseline,
            spans=spans,
            truncated=len(words) > len(explained),
        )
