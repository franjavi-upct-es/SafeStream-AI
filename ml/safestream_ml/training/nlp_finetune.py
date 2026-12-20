# ml/safestream_ml/training/nlp_finetune.py
"""Fine-tune a text classifier on a Jigsaw-format CSV (multi-label).

The Phase 2 baseline is DistilBERT fine-tuned on the Jigsaw Toxic Comment
training split, which must be downloaded separately (Kaggle terms; never
committed):

    uv run python -m safestream_ml.training.nlp_finetune \\
        --train-csv data/jigsaw/train.csv \\
        --output-dir data/models/nlp-distilbert \\
        --base-model distilbert/distilbert-base-uncased \\
        --base-revision 12040accade4e8a0f71eabdb258fecc2e7e948be

Then point models.yaml at it (`uri: file:///models/nlp-distilbert`).
The output directory holds the model, the tokenizer and
`training_report.json` (data size, hyper-parameters, validation metrics).
"""

import argparse
import csv
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import torch
from transformers import AutoModelForSequenceClassification, AutoTokenizer

from safestream_ml.evaluation.metrics import multilabel_report
from safestream_ml.loading import make_world_readable
from safestream_ml.training.common import (
    batches,
    seed_everything,
    split_indices,
    write_report,
)

LABELS = (
    "toxic",
    "severe_toxic",
    "obscene",
    "threat",
    "insult",
    "identity_hate",
)


@dataclass(frozen=True)
class Example:
    text: str
    labels: tuple[float, ...]


def read_jigsaw(path: Path, limit: int | None = None) -> list[Example]:
    """Labelled rows only (all six labels in {0, 1}); blank texts skipped."""
    examples: list[Example] = []
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        missing = {"comment_text", *LABELS} - set(reader.fieldnames or ())
        if missing:
            raise ValueError(f"{path}: missing column(s) {sorted(missing)}")
        for row in reader:
            text = (row["comment_text"] or "").strip()
            try:
                values = tuple(int(row[label]) for label in LABELS)
            except ValueError:
                continue
            if not text or any(v not in (0, 1) for v in values):
                continue
            examples.append(Example(text, tuple(float(v) for v in values)))
            if limit and len(examples) >= limit:
                break
    return examples


def evaluate(
    model: Any,
    tokenizer: Any,
    examples: Sequence[Example],
    args: argparse.Namespace,
) -> dict[str, Any]:
    model.eval()
    scores: dict[str, list[float]] = {label: [] for label in LABELS}
    truth: dict[str, list[int]] = {label: [] for label in LABELS}
    with torch.inference_mode():
        for batch in batches(list(examples), args.batch_size):
            enc = tokenizer(
                [e.text for e in batch],
                truncation=True,
                max_length=args.max_length,
                padding=True,
                return_tensors="pt",
            )
            probs = torch.sigmoid(model(**enc).logits).tolist()
            for example, row in zip(batch, probs, strict=True):
                for i, label in enumerate(LABELS):
                    scores[label].append(row[i])
                    truth[label].append(int(example.labels[i]))
    return multilabel_report(truth, scores)


def train(args: argparse.Namespace) -> dict[str, Any]:
    seed_everything(args.seed)
    examples = read_jigsaw(args.train_csv, args.limit)
    train_idx, val_idx = split_indices(
        len(examples), args.val_fraction, args.seed
    )
    train_set = [examples[i] for i in train_idx]
    val_set = [examples[i] for i in val_idx]

    revision = {"revision": args.base_revision} if args.base_revision else {}
    tokenizer = AutoTokenizer.from_pretrained(args.base_model, **revision)
    model = AutoModelForSequenceClassification.from_pretrained(
        args.base_model,
        num_labels=len(LABELS),
        problem_type="multi_label_classification",
        id2label=dict(enumerate(LABELS)),
        label2id={label: i for i, label in enumerate(LABELS)},
        ignore_mismatched_sizes=True,
        **revision,
    )
    optimizer = torch.optim.AdamW(
        model.parameters(), lr=args.lr, weight_decay=0.01
    )
    steps = args.epochs * max(1, -(-len(train_set) // args.batch_size))
    scheduler = torch.optim.lr_scheduler.LinearLR(
        optimizer, start_factor=1.0, end_factor=0.0, total_iters=steps
    )

    started = time.monotonic()
    losses: list[float] = []
    rng = torch.Generator().manual_seed(args.seed)
    for _epoch in range(args.epochs):
        model.train()
        order = torch.randperm(len(train_set), generator=rng).tolist()
        for batch in batches([train_set[i] for i in order], args.batch_size):
            enc = tokenizer(
                [e.text for e in batch],
                truncation=True,
                max_length=args.max_length,
                padding=True,
                return_tensors="pt",
            )
            target = torch.tensor([e.labels for e in batch])
            loss = model(**enc, labels=target).loss
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            optimizer.step()
            scheduler.step()
            optimizer.zero_grad()
            losses.append(float(loss.detach()))

    metrics = evaluate(model, tokenizer, val_set, args)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    model.save_pretrained(args.output_dir)
    tokenizer.save_pretrained(args.output_dir)
    make_world_readable(args.output_dir)
    report = {
        "task": "multi_label",
        "base_model": args.base_model,
        "base_revision": args.base_revision,
        "train_rows": len(train_set),
        "validation_rows": len(val_set),
        "epochs": args.epochs,
        "batch_size": args.batch_size,
        "learning_rate": args.lr,
        "max_length": args.max_length,
        "seed": args.seed,
        "final_train_loss": losses[-1] if losses else None,
        "train_seconds": round(time.monotonic() - started, 1),
        "validation": metrics,
    }
    write_report(args.output_dir, report)
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m safestream_ml.training.nlp_finetune"
    )
    p.add_argument("--train-csv", type=Path, required=True)
    p.add_argument("--output-dir", type=Path, required=True)
    p.add_argument(
        "--base-model", default="distilbert/distilbert-base-uncased"
    )
    p.add_argument(
        "--base-revision", default=None, help="Hub commit SHA to pin"
    )
    p.add_argument("--epochs", type=int, default=2)
    p.add_argument("--batch-size", type=int, default=16)
    p.add_argument("--max-length", type=int, default=256)
    p.add_argument("--lr", type=float, default=5e-5)
    p.add_argument("--val-fraction", type=float, default=0.1)
    p.add_argument(
        "--limit", type=int, default=None, help="use only the first N rows"
    )
    p.add_argument("--seed", type=int, default=13)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    report = train(parse_args(argv))
    print(
        f"validation macro ROC-AUC: {report['validation']['macro_roc_auc']} "
        f"({report['validation_rows']} rows)"
    )


if __name__ == "__main__":
    main()
