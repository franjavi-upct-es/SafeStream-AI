# ml/safestream_ml/training/common.py
"""Helpers shared by the fine-tuning scripts."""

import json
import random
from pathlib import Path
from typing import Any

import torch


def seed_everything(seed: int) -> None:
    random.seed(seed)
    torch.manual_seed(seed)


def split_indices(
    n: int, val_fraction: float, seed: int
) -> tuple[list[int], list[int]]:
    """Shuffled train/validation split; validation keeps at least one row."""
    if not 0 < val_fraction < 1:
        raise ValueError("val_fraction must be between 0 and 1")
    if n < 2:
        raise ValueError("need at least two examples to split")
    indices = list(range(n))
    random.Random(seed).shuffle(indices)
    n_val = max(1, round(n * val_fraction))
    return indices[n_val:], indices[:n_val]


def batches[T](items: list[T], size: int) -> list[list[T]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def write_report(out_dir: Path, report: dict[str, Any]) -> Path:
    path = out_dir / "training_report.json"
    path.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return path
