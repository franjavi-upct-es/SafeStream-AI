# ml/safestream_ml/testing.py
"""Tiny, randomly initialised models for tests and CI. Never for real traffic.

They have the same shapes and label sets as the production models (six
Jigsaw labels; normal/nsfw; a pooled, normalised sentence embedder), build in
about a second without network access, and weigh a few hundred kilobytes, so
the whole pipeline can be exercised without downloading gigabytes.

    python -m safestream_ml.testing data/models --container-root /models

writes `tiny-nlp/`, `tiny-cv/`, `tiny-embedding/` and a `models.yaml` that points at them via
`file://<container-root>/...`.
"""

import argparse
import tempfile
from pathlib import Path

import torch
import yaml
from transformers import (
    BertConfig,
    BertForSequenceClassification,
    BertModel,
    BertTokenizerFast,
    ViTConfig,
    ViTForImageClassification,
    ViTImageProcessor,
)

from safestream_ml.loading import make_world_readable

JIGSAW_LABELS = (
    "toxic",
    "severe_toxic",
    "obscene",
    "threat",
    "insult",
    "identity_hate",
)
_WORDS = [
    "hello",
    "world",
    "thanks",
    "for",
    "the",
    "link",
    "comment",
    "about",
    "match",
    "library",
    "recipe",
    "bus",
    "schedule",
    "with",
    "a",
    "comma",
    "you",
    "are",
    "an",
    "idiot",
    "great",
    "photo",
    "harbour",
    "this",
    "tutorial",
    "finally",
    "made",
    "recursion",
    "click",
    "lovely",
    "weather",
    "market",
    "today",
]


TINY_EMBEDDING_DIMENSION = 32


def _write_vocab(out_dir: Path) -> Path:
    vocab = [
        "[PAD]",
        "[UNK]",
        "[CLS]",
        "[SEP]",
        "[MASK]",
        *sorted(set(_WORDS)),
        ",",
        ".",
    ]
    vocab_file = out_dir / "vocab.txt"
    vocab_file.write_text("\n".join(vocab) + "\n", encoding="utf-8")
    return vocab_file


def build_tiny_text_model(out_dir: Path, *, seed: int = 0) -> Path:
    torch.manual_seed(seed)
    out_dir.mkdir(parents=True, exist_ok=True)
    vocab_file = _write_vocab(out_dir)
    tokenizer = BertTokenizerFast(
        vocab_file=str(vocab_file), do_lower_case=True
    )
    config = BertConfig(
        vocab_size=tokenizer.vocab_size,
        hidden_size=32,
        num_hidden_layers=1,
        num_attention_heads=2,
        intermediate_size=37,
        max_position_embeddings=128,
        num_labels=len(JIGSAW_LABELS),
        problem_type="multi_label_classification",
        id2label=dict(enumerate(JIGSAW_LABELS)),
        label2id={label: i for i, label in enumerate(JIGSAW_LABELS)},
    )
    BertForSequenceClassification(config).save_pretrained(out_dir)
    tokenizer.save_pretrained(out_dir)
    make_world_readable(out_dir)
    return out_dir


def build_tiny_image_model(out_dir: Path, *, seed: int = 0) -> Path:
    torch.manual_seed(seed)
    out_dir.mkdir(parents=True, exist_ok=True)
    labels = ("normal", "nsfw")
    config = ViTConfig(
        image_size=32,
        patch_size=8,
        num_channels=3,
        hidden_size=32,
        num_hidden_layers=1,
        num_attention_heads=2,
        intermediate_size=37,
        num_labels=len(labels),
        id2label=dict(enumerate(labels)),
        label2id={label: i for i, label in enumerate(labels)},
    )
    ViTForImageClassification(config).save_pretrained(out_dir)
    ViTImageProcessor(size={"height": 32, "width": 32}).save_pretrained(
        out_dir
    )
    make_world_readable(out_dir)
    return out_dir


def build_tiny_embedding_model(out_dir: Path, *, seed: int = 0) -> Path:
    """BERT encoder + mean pooling + L2 normalisation, saved as a
    SentenceTransformers model (same module layout as all-MiniLM-L6-v2)."""
    from sentence_transformers import SentenceTransformer
    from sentence_transformers.sentence_transformer.modules import (
        Normalize,
        Pooling,
        Transformer,
    )

    torch.manual_seed(seed)
    scratch = tempfile.TemporaryDirectory(prefix="tiny-encoder-")
    encoder_dir = Path(scratch.name)
    vocab_file = _write_vocab(encoder_dir)
    tokenizer = BertTokenizerFast(
        vocab_file=str(vocab_file), do_lower_case=True
    )
    config = BertConfig(
        vocab_size=tokenizer.vocab_size,
        hidden_size=TINY_EMBEDDING_DIMENSION,
        num_hidden_layers=1,
        num_attention_heads=2,
        intermediate_size=37,
        max_position_embeddings=128,
    )
    BertModel(config).save_pretrained(encoder_dir)
    tokenizer.save_pretrained(encoder_dir)
    model = SentenceTransformer(
        modules=[
            Transformer(str(encoder_dir), max_seq_length=64),
            Pooling(TINY_EMBEDDING_DIMENSION, pooling_mode="mean"),
            Normalize(),
        ],
        device="cpu",
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    model.save(str(out_dir))
    scratch.cleanup()
    make_world_readable(out_dir)
    return out_dir


def write_tiny_models(root: Path, container_root: str | None = None) -> Path:
    """Build every tiny model and a models.yaml; returns the YAML path."""
    build_tiny_text_model(root / "tiny-nlp")
    build_tiny_image_model(root / "tiny-cv")
    build_tiny_embedding_model(root / "tiny-embedding")
    base = (container_root or str(root.resolve())).rstrip("/")
    config = {
        "nlp": {
            "name": "tiny-nlp",
            "uri": f"file://{base}/tiny-nlp",
            "version": "tiny-0",
            "task": "multi_label",
            "max_length": 64,
        },
        "cv": {
            "name": "tiny-cv",
            "uri": f"file://{base}/tiny-cv",
            "version": "tiny-0",
            "task": "single_label",
            "ignore_labels": ["normal"],
        },
        "embedding": {
            "name": "tiny-embedding",
            "uri": f"file://{base}/tiny-embedding",
            "version": "tiny-0",
            "task": "embedding",
            "max_length": 64,
            "dimension": TINY_EMBEDDING_DIMENSION,
        },
    }
    path = root / "models.yaml"
    path.write_text(
        "# Generated by `python -m safestream_ml.testing`. Tiny random models:\n"
        "# for tests and CI only, never for real moderation.\n"
        + yaml.safe_dump(config, sort_keys=False),
        encoding="utf-8",
    )
    return path


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m safestream_ml.testing")
    parser.add_argument("out_dir", type=Path)
    parser.add_argument(
        "--container-root",
        help="path where out_dir is mounted inside containers (default: out_dir)",
    )
    args = parser.parse_args(argv)
    print(write_tiny_models(args.out_dir, args.container_root))


if __name__ == "__main__":
    main()
