# tests/integration/make_jigsaw_csv.py
"""Write a small, generated CSV in the Jigsaw Toxic Comment format.

Used by the integration smoke test to exercise the labelled-source path
(content.raw + content.ground_truth) without downloading or committing the
real dataset (rule 2). Texts are benign and labels are random: the file tests
plumbing, not model quality.

Usage:
    python tests/integration/make_jigsaw_csv.py data/jigsaw/train.csv [rows]
"""

import csv
import random
import sys
from pathlib import Path

LABELS = (
    "toxic",
    "severe_toxic",
    "obscene",
    "threat",
    "insult",
    "identity_hate",
)
TOPICS = ("the match", "the new library", "this recipe", "the bus schedule")


def write_jigsaw_csv(path: Path, rows: int = 50, seed: int = 42) -> None:
    rng = random.Random(seed)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(("id", "comment_text", *LABELS))
        for index in range(rows):
            text = f"Comment {index} about {rng.choice(TOPICS)}, with a comma."
            writer.writerow(
                (f"{index:016x}", text, *(rng.randint(0, 1) for _ in LABELS))
            )


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__)
    write_jigsaw_csv(
        Path(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) == 3 else 50
    )
