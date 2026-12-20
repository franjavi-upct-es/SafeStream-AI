# ml/tests/test_training.py
"""Fine-tuning scripts end to end on tiny models and generated data."""

import csv
import io
import json
import random
from pathlib import Path

import pytest
from PIL import Image

from safestream_ml.config import ModelSpec
from safestream_ml.inference.cv_predictor import ImageClassifier, decode_image
from safestream_ml.inference.nlp_predictor import TextClassifier
from safestream_ml.training import cv_finetune, nlp_finetune
from safestream_ml.training.common import split_indices

LABELS = nlp_finetune.LABELS


def write_jigsaw(path: Path, rows: int) -> Path:
    rng = random.Random(1)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(("id", "comment_text", *LABELS))
        for i in range(rows):
            toxic = i % 2
            text = "you are an idiot" if toxic else "thanks for the link"
            writer.writerow(
                (f"{i:x}", text, toxic, 0, 0, 0, toxic, rng.randint(0, 1))
            )
        writer.writerow(
            ("unlabelled", "test split row", -1, -1, -1, -1, -1, -1)
        )
        writer.writerow(("blank", "  ", 0, 0, 0, 0, 0, 0))
    return path


def test_read_jigsaw_keeps_only_labelled_rows(tmp_path: Path) -> None:
    examples = nlp_finetune.read_jigsaw(write_jigsaw(tmp_path / "t.csv", 6))
    assert len(examples) == 6
    assert examples[1].labels[0] == 1.0
    assert len(nlp_finetune.read_jigsaw(tmp_path / "t.csv", limit=3)) == 3


def test_read_jigsaw_requires_label_columns(tmp_path: Path) -> None:
    path = tmp_path / "bad.csv"
    path.write_text("id,comment_text\n1,hi\n")
    with pytest.raises(ValueError, match="missing column"):
        nlp_finetune.read_jigsaw(path)


def test_split_is_deterministic_and_disjoint() -> None:
    train, val = split_indices(10, 0.2, seed=3)
    assert (train, val) == split_indices(10, 0.2, seed=3)
    assert len(val) == 2 and not set(train) & set(val)
    with pytest.raises(ValueError):
        split_indices(1, 0.5, 0)


def test_nlp_finetune_writes_a_servable_model_and_report(
    tmp_path: Path, tiny_root: Path
) -> None:
    out = tmp_path / "nlp-ft"
    report = nlp_finetune.train(
        nlp_finetune.parse_args(
            [
                "--train-csv",
                str(write_jigsaw(tmp_path / "train.csv", 40)),
                "--output-dir",
                str(out),
                "--base-model",
                str(tiny_root / "tiny-nlp"),
                "--epochs",
                "2",
                "--batch-size",
                "8",
                "--max-length",
                "16",
                "--lr",
                "1e-3",
            ]
        )
    )

    assert report["train_rows"] == 36 and report["validation_rows"] == 4
    assert (
        json.loads((out / "training_report.json").read_text())["epochs"] == 2
    )
    served = TextClassifier.load(
        ModelSpec(
            name="ft", uri=f"file://{out}", task="multi_label", max_length=16
        )
    )
    assert served.categories == list(LABELS)
    [scores] = served.predict(["you are an idiot"])
    assert 0 <= scores["toxic"] <= 1


def write_image_folder(root: Path, per_class: int) -> Path:
    for name, colour in (("normal", (20, 200, 20)), ("nsfw", (220, 20, 20))):
        (root / name).mkdir(parents=True)
        for i in range(per_class):
            buffer = io.BytesIO()
            Image.new("RGB", (40, 40), colour).save(buffer, format="PNG")
            (root / name / f"{i}.png").write_bytes(buffer.getvalue())
    return root


def test_cv_finetune_writes_a_servable_model_and_report(
    tmp_path: Path, tiny_root: Path
) -> None:
    out = tmp_path / "cv-ft"
    report = cv_finetune.train(
        cv_finetune.parse_args(
            [
                "--data-dir",
                str(write_image_folder(tmp_path / "images", 6)),
                "--output-dir",
                str(out),
                "--base-model",
                str(tiny_root / "tiny-cv"),
                "--epochs",
                "2",
                "--batch-size",
                "4",
                "--lr",
                "1e-3",
            ]
        )
    )

    assert report["classes"] == ["normal", "nsfw"]
    assert 0.0 <= report["validation"]["accuracy"] <= 1.0
    served = ImageClassifier.load(
        ModelSpec(
            name="ft",
            uri=f"file://{out}",
            task="single_label",
            ignore_labels=["normal"],
        )
    )
    image = decode_image((tmp_path / "images" / "nsfw" / "0.png").read_bytes())
    assert list(served.predict([image])[0]) == ["nsfw"]


def test_image_folder_needs_two_classes(tmp_path: Path) -> None:
    (tmp_path / "only").mkdir()
    with pytest.raises(ValueError, match="two class"):
        cv_finetune.read_image_folder(tmp_path)


def test_saved_models_are_readable_by_other_users(tiny_root: Path) -> None:
    import stat

    for path in (tiny_root / "tiny-nlp").rglob("*"):
        assert path.stat().st_mode & stat.S_IROTH, path
