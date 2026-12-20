# ml/safestream_ml/training/cv_finetune.py
"""Fine-tune an image classifier on a folder-per-class dataset (single-label).

    data/images-labelled/
        normal/*.jpg
        nsfw/*.jpg
        violence/*.jpg

    uv run python -m safestream_ml.training.cv_finetune \\
        --data-dir data/images-labelled \\
        --output-dir data/models/cv-vit \\
        --base-model google/vit-base-patch16-224-in21k \\
        --base-revision b4569560a39a0f1af58e3ddaf17facf20ab919b0

Class names become model labels; list benign ones under `ignore_labels` in
models.yaml. Datasets are mounted locally and never committed (rule 2).
"""

import argparse
import time
from pathlib import Path
from typing import Any

import torch
from transformers import AutoImageProcessor, AutoModelForImageClassification

from safestream_ml.evaluation.metrics import multilabel_report
from safestream_ml.inference.cv_predictor import decode_image
from safestream_ml.loading import make_world_readable
from safestream_ml.training.common import (
    batches,
    seed_everything,
    split_indices,
    write_report,
)

IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png", ".webp", ".gif"}


def read_image_folder(root: Path) -> tuple[list[str], list[tuple[Path, int]]]:
    classes = sorted(p.name for p in root.iterdir() if p.is_dir())
    if len(classes) < 2:
        raise ValueError(f"{root}: need at least two class sub-directories")
    items = [
        (path, index)
        for index, name in enumerate(classes)
        for path in sorted((root / name).rglob("*"))
        if path.suffix.lower() in IMAGE_SUFFIXES
    ]
    if not items:
        raise ValueError(f"{root}: no images found")
    return classes, items


def _pixels(processor: Any, paths: list[Path]) -> torch.Tensor:
    images = [decode_image(p.read_bytes()) for p in paths]
    pixels: torch.Tensor = processor(images=images, return_tensors="pt")[
        "pixel_values"
    ]
    return pixels


def train(args: argparse.Namespace) -> dict[str, Any]:
    seed_everything(args.seed)
    classes, items = read_image_folder(args.data_dir)
    train_idx, val_idx = split_indices(
        len(items), args.val_fraction, args.seed
    )
    train_set = [items[i] for i in train_idx]
    val_set = [items[i] for i in val_idx]

    revision = {"revision": args.base_revision} if args.base_revision else {}
    processor = AutoImageProcessor.from_pretrained(args.base_model, **revision)
    model = AutoModelForImageClassification.from_pretrained(
        args.base_model,
        num_labels=len(classes),
        id2label=dict(enumerate(classes)),
        label2id={name: i for i, name in enumerate(classes)},
        ignore_mismatched_sizes=True,
        **revision,
    )
    optimizer = torch.optim.AdamW(
        model.parameters(), lr=args.lr, weight_decay=0.01
    )

    started = time.monotonic()
    losses: list[float] = []
    rng = torch.Generator().manual_seed(args.seed)
    for _epoch in range(args.epochs):
        model.train()
        order = torch.randperm(len(train_set), generator=rng).tolist()
        for batch in batches([train_set[i] for i in order], args.batch_size):
            pixels = _pixels(processor, [p for p, _ in batch])
            target = torch.tensor([label for _, label in batch])
            loss = model(pixel_values=pixels, labels=target).loss
            loss.backward()
            optimizer.step()
            optimizer.zero_grad()
            losses.append(float(loss.detach()))

    model.eval()
    scores: dict[str, list[float]] = {name: [] for name in classes}
    truth: dict[str, list[int]] = {name: [] for name in classes}
    correct = 0
    with torch.inference_mode():
        for batch in batches(val_set, args.batch_size):
            probs = torch.softmax(
                model(
                    pixel_values=_pixels(processor, [p for p, _ in batch])
                ).logits,
                -1,
            ).tolist()
            for (_, label), row in zip(batch, probs, strict=True):
                correct += int(
                    max(range(len(row)), key=row.__getitem__) == label
                )
                for i, name in enumerate(classes):
                    scores[name].append(row[i])
                    truth[name].append(int(label == i))

    args.output_dir.mkdir(parents=True, exist_ok=True)
    model.save_pretrained(args.output_dir)
    processor.save_pretrained(args.output_dir)
    make_world_readable(args.output_dir)
    report = {
        "task": "single_label",
        "classes": classes,
        "base_model": args.base_model,
        "base_revision": args.base_revision,
        "train_images": len(train_set),
        "validation_images": len(val_set),
        "epochs": args.epochs,
        "batch_size": args.batch_size,
        "learning_rate": args.lr,
        "seed": args.seed,
        "final_train_loss": losses[-1] if losses else None,
        "train_seconds": round(time.monotonic() - started, 1),
        "validation": {
            "accuracy": correct / len(val_set),
            **multilabel_report(truth, scores),
        },
    }
    write_report(args.output_dir, report)
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m safestream_ml.training.cv_finetune"
    )
    p.add_argument("--data-dir", type=Path, required=True)
    p.add_argument("--output-dir", type=Path, required=True)
    p.add_argument("--base-model", default="google/vit-base-patch16-224-in21k")
    p.add_argument(
        "--base-revision", default=None, help="Hub commit SHA to pin"
    )
    p.add_argument("--epochs", type=int, default=3)
    p.add_argument("--batch-size", type=int, default=16)
    p.add_argument("--lr", type=float, default=5e-5)
    p.add_argument("--val-fraction", type=float, default=0.2)
    p.add_argument("--seed", type=int, default=13)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    report = train(parse_args(argv))
    print(f"validation accuracy: {report['validation']['accuracy']:.3f}")


if __name__ == "__main__":
    main()
