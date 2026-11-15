# ml/safestream_ml/evaluation/metrics.py
"""Dependency-free classification metrics for training reports.

ROC-AUC uses the rank (Mann-Whitney U) formulation with tie correction, so it
matches scikit-learn's `roc_auc_score` without pulling it into the images.
"""

from collections.abc import Mapping, Sequence


def roc_auc(labels: Sequence[int], scores: Sequence[float]) -> float | None:
    """Area under the ROC curve; None when only one class is present."""
    if len(labels) != len(scores):
        raise ValueError("labels and scores must have the same length")
    positives = sum(1 for y in labels if y == 1)
    negatives = len(labels) - positives
    if positives == 0 or negatives == 0:
        return None

    order = sorted(range(len(scores)), key=lambda i: scores[i])
    ranks = [0.0] * len(scores)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and scores[order[j + 1]] == scores[order[i]]:
            j += 1
        average_rank = (i + j) / 2 + 1  # 1-based, averaged over ties
        for k in range(i, j + 1):
            ranks[order[k]] = average_rank
        i = j + 1

    positive_rank_sum = sum(
        r for r, y in zip(ranks, labels, strict=True) if y == 1
    )
    u = positive_rank_sum - positives * (positives + 1) / 2
    return u / (positives * negatives)


def precision_recall_at(
    labels: Sequence[int], scores: Sequence[float], threshold: float
) -> dict[str, float]:
    tp = sum(
        1
        for y, s in zip(labels, scores, strict=True)
        if y == 1 and s >= threshold
    )
    fp = sum(
        1
        for y, s in zip(labels, scores, strict=True)
        if y == 0 and s >= threshold
    )
    fn = sum(
        1
        for y, s in zip(labels, scores, strict=True)
        if y == 1 and s < threshold
    )
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall
        else 0.0
    )
    return {"precision": precision, "recall": recall, "f1": f1}


def multilabel_report(
    labels: Mapping[str, Sequence[int]],
    scores: Mapping[str, Sequence[float]],
    *,
    threshold: float = 0.5,
) -> dict[str, object]:
    """Per-label AUC and P/R/F1, plus the macro AUC over defined labels."""
    per_label: dict[str, dict[str, float | None]] = {}
    for name, y in labels.items():
        auc = roc_auc(y, scores[name])
        per_label[name] = {
            "roc_auc": auc,
            "support": float(sum(y)),
            **precision_recall_at(y, scores[name], threshold),
        }
    defined = [
        v["roc_auc"] for v in per_label.values() if v["roc_auc"] is not None
    ]
    return {
        "threshold": threshold,
        "macro_roc_auc": sum(defined) / len(defined) if defined else None,
        "labels": per_label,
    }
