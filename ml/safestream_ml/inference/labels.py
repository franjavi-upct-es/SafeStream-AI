# ml/safestream_ml/inference/labels.py
"""Shared post-processing: logits -> probabilities -> category scores."""

from collections.abc import Mapping

import torch

from safestream_ml.config import ModelSpec, category_for


def category_index(
    id2label: Mapping[int, str], spec: ModelSpec
) -> list[tuple[int, str]]:
    """(logit index, category) pairs, validated once at load time."""
    pairs: list[tuple[int, str]] = []
    seen: dict[str, str] = {}
    for index in sorted(id2label):
        label = id2label[index]
        category = category_for(label, spec)
        if category is None:
            continue
        if category in seen:
            raise ValueError(
                f"{spec.name}: labels {seen[category]!r} and {label!r} both map to {category!r}"
            )
        seen[category] = label
        pairs.append((index, category))
    if not pairs:
        raise ValueError(
            f"{spec.name}: every label is ignored; nothing to score"
        )
    unknown = set(spec.ignore_labels) | set(spec.label_map)
    unknown -= set(id2label.values())
    if unknown:
        raise ValueError(
            f"{spec.name}: config names labels the model lacks: {sorted(unknown)}"
        )
    return pairs


def probabilities(logits: torch.Tensor, spec: ModelSpec) -> torch.Tensor:
    if spec.task == "multi_label":
        return torch.sigmoid(logits)
    return torch.softmax(logits, dim=-1)


def to_scores(
    probs: torch.Tensor, pairs: list[tuple[int, str]]
) -> list[dict[str, float]]:
    rows = probs.detach().cpu().tolist()
    return [
        {category: round(float(row[i]), 6) for i, category in pairs}
        for row in rows
    ]
