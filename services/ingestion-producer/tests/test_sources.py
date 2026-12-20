# services/ingestion-producer/tests/test_sources.py
"""Synthetic and file-based sources."""

import io
import random
from itertools import islice
from pathlib import Path

import pytest
from PIL import Image

from ingestion_producer.sources import (
    JIGSAW_TAXONOMY,
    MAX_TEXT_CHARS,
    ImageDirectorySource,
    JigsawCsvSource,
    SyntheticImageSource,
    SyntheticTextSource,
)

JIGSAW_HEADER = (
    "id,comment_text,toxic,severe_toxic,obscene,threat,insult,identity_hate\n"
)


def write_csv(tmp_path: Path, body: str, header: str = JIGSAW_HEADER) -> Path:
    path = tmp_path / "train.csv"
    path.write_text(header + body, encoding="utf-8")
    return path


# -- synthetic text -----------------------------------------------------------


def test_synthetic_text_is_deterministic_for_a_seed() -> None:
    first = [i.text for i in SyntheticTextSource(random.Random(1), 20)]
    second = [i.text for i in SyntheticTextSource(random.Random(1), 20)]
    assert first == second
    assert len(set(first)) > 5


def test_synthetic_text_items_have_no_labels() -> None:
    item = next(iter(SyntheticTextSource(random.Random(1), 1)))
    assert item.labels is None
    assert item.source == "api"
    assert item.metadata == {"dataset": "synthetic", "lang": "en"}
    assert 0 < len(item.text) <= MAX_TEXT_CHARS


def test_each_pass_yields_items_per_pass() -> None:
    source = SyntheticTextSource(random.Random(1), items_per_pass=3)
    assert len(list(source)) == 3
    assert len(list(source)) == 3


def test_items_per_pass_must_be_positive() -> None:
    with pytest.raises(ValueError):
        SyntheticTextSource(random.Random(), items_per_pass=0)


# -- jigsaw -------------------------------------------------------------------


def test_jigsaw_rows_carry_text_metadata_and_labels(tmp_path: Path) -> None:
    path = write_csv(
        tmp_path,
        'a1,"Hello, world",0,0,0,0,0,0\nb2,You are an idiot,1,0,0,0,1,0\n',
    )

    items = list(JigsawCsvSource(path))

    assert [i.text for i in items] == ["Hello, world", "You are an idiot"]
    assert items[0].source == "jigsaw"
    assert items[0].metadata == {"dataset": "jigsaw", "upstream_id": "a1"}
    assert items[1].labels == {
        "toxic": 1,
        "severe_toxic": 0,
        "obscene": 0,
        "threat": 0,
        "insult": 1,
        "identity_hate": 0,
    }
    assert items[1].taxonomy == JIGSAW_TAXONOMY


def test_jigsaw_test_split_rows_marked_minus_one_have_no_labels(
    tmp_path: Path,
) -> None:
    path = write_csv(tmp_path, "c3,unlabelled,-1,-1,-1,-1,-1,-1\n")
    [item] = JigsawCsvSource(path)
    assert item.labels is None


def test_jigsaw_without_label_columns_has_no_labels(tmp_path: Path) -> None:
    path = write_csv(tmp_path, "d4,just text\n", header="id,comment_text\n")
    [item] = JigsawCsvSource(path)
    assert item.labels is None


def test_jigsaw_skips_blank_comments(tmp_path: Path) -> None:
    path = write_csv(tmp_path, 'e5,"   ",0,0,0,0,0,0\nf6,kept,0,0,0,0,0,0\n')
    assert [i.text for i in JigsawCsvSource(path)] == ["kept"]


def test_jigsaw_truncates_overlong_comments(tmp_path: Path) -> None:
    long_text = "x" * (MAX_TEXT_CHARS + 50)
    path = write_csv(tmp_path, f"g7,{long_text},0,0,0,0,0,0\n")
    [item] = JigsawCsvSource(path)
    assert len(item.text) == MAX_TEXT_CHARS
    assert item.metadata["truncated"] is True


def test_jigsaw_requires_text_columns(tmp_path: Path) -> None:
    path = write_csv(tmp_path, "1,2\n", header="foo,bar\n")
    with pytest.raises(ValueError, match="comment_text"):
        list(JigsawCsvSource(path))


def test_jigsaw_is_re_iterable(tmp_path: Path) -> None:
    path = write_csv(tmp_path, "h8,again,0,0,0,0,0,0\n")
    source = JigsawCsvSource(path)
    assert len(list(source)) == len(list(source)) == 1


# -- synthetic images ---------------------------------------------------------


def test_synthetic_images_are_valid_pngs_with_metadata() -> None:
    item = next(iter(SyntheticImageSource(random.Random(3), 1)))

    image = Image.open(io.BytesIO(item.data))
    assert image.format == "PNG"
    assert image.size == (item.metadata["width"], item.metadata["height"])
    assert item.mime_type == "image/png"
    assert item.extension == "png"
    assert item.source == "image-dataset"
    assert item.metadata["dataset"] == "synthetic"


def test_synthetic_images_are_deterministic_for_a_seed() -> None:
    a = [i.data for i in SyntheticImageSource(random.Random(5), 3)]
    b = [i.data for i in SyntheticImageSource(random.Random(5), 3)]
    assert a == b
    assert len(set(a)) == 3


# -- image directory ----------------------------------------------------------


def png_bytes(size: tuple[int, int] = (4, 4)) -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", size, (10, 20, 30)).save(buffer, format="PNG")
    return buffer.getvalue()


def test_image_directory_yields_supported_files_in_order(
    tmp_path: Path,
) -> None:
    (tmp_path / "nested").mkdir()
    (tmp_path / "b.PNG").write_bytes(png_bytes())
    (tmp_path / "nested" / "a.jpeg").write_bytes(b"jpeg-bytes")
    (tmp_path / "notes.txt").write_text("ignore me")

    items = list(ImageDirectorySource(tmp_path, max_bytes=1_000_000))

    assert [i.metadata["filename"] for i in items] == [
        "b.PNG",
        "nested/a.jpeg",
    ]
    assert [i.mime_type for i in items] == ["image/png", "image/jpeg"]
    assert [i.extension for i in items] == ["png", "jpg"]
    assert all(i.metadata["dataset"] == "directory" for i in items)


def test_image_directory_skips_oversized_files(tmp_path: Path) -> None:
    (tmp_path / "big.png").write_bytes(b"x" * 100)
    (tmp_path / "small.png").write_bytes(b"x" * 10)
    items = list(ImageDirectorySource(tmp_path, max_bytes=50))
    assert [i.metadata["filename"] for i in items] == ["small.png"]


def test_missing_image_directory_fails_clearly(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="image directory"):
        list(ImageDirectorySource(tmp_path / "missing", max_bytes=1))


def test_synthetic_streams_are_unbounded_only_through_looping() -> None:
    source = SyntheticTextSource(random.Random(1), items_per_pass=2)
    assert len(list(islice(iter(source), 10))) == 2
