# services/ingestion-producer/ingestion_producer/sources.py
"""Content sources.

Every source is re-iterable: each `iter()` starts a new pass, which is how the
pipeline loops a dataset. Sources never touch Kafka or object storage.

* `SyntheticTextSource`   benign generated comments (default, no downloads)
* `JigsawCsvSource`       Jigsaw Toxic Comment CSV mounted at runtime; carries
                          reference labels for MLOps analytics (ADR-0009)
* `SyntheticImageSource`  generated PNGs: shapes, colours, a caption (ADR-0010)
* `ImageDirectorySource`  images from a mounted directory (never committed)
"""

import csv
import io
import random
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

from PIL import Image, ImageDraw
from pydantic import JsonValue

from safestream_common.logging import get_logger
from safestream_common.schemas import Source

_log = get_logger(__name__)

MAX_TEXT_CHARS = 20_000  # content_event.schema.json payload.text maxLength
JIGSAW_TAXONOMY = "jigsaw_toxic_comment"
JIGSAW_LABELS = (
    "toxic",
    "severe_toxic",
    "obscene",
    "threat",
    "insult",
    "identity_hate",
)


@dataclass(frozen=True, slots=True)
class TextItem:
    text: str
    source: Source
    metadata: dict[str, JsonValue] = field(default_factory=dict)
    labels: dict[str, int] | None = None
    taxonomy: str | None = None


@dataclass(frozen=True, slots=True)
class ImageItem:
    data: bytes
    mime_type: str
    extension: str
    source: Source
    metadata: dict[str, JsonValue] = field(default_factory=dict)


# --------------------------------------------------------------------------
# Text
# --------------------------------------------------------------------------

_OPENERS = (
    "Thanks for sharing this",
    "I tried the recipe last weekend",
    "Great photo of the harbour",
    "Does anyone know when the next update ships",
    "The new bike lane on my street",
    "Our team finished the hackathon project",
    "This tutorial finally made recursion click",
    "The museum's late opening on Fridays",
    "I disagree with the referee's call",
    "Lovely weather for the market today",
)
_MIDDLES = (
    "and it worked better than expected",
    "although the instructions could be clearer",
    "so I wrote a short summary for the group",
    "and the comments here helped a lot",
    "but I would like to see more sources",
    "which surprised me in a good way",
    "after reading the whole thread",
    "even though it took two attempts",
)
_CLOSERS = (
    "Looking forward to the next one.",
    "Happy to answer questions.",
    "Any recommendations are welcome.",
    "Cheers!",
    "I will post an update soon.",
    "Thanks again to everyone involved.",
)


class SyntheticTextSource:
    """Generated, benign English comments. No reference labels."""

    def __init__(self, rng: random.Random, items_per_pass: int = 500) -> None:
        if items_per_pass < 1:
            raise ValueError("items_per_pass must be >= 1")
        self._rng = rng
        self._items_per_pass = items_per_pass

    def __iter__(self) -> Iterator[TextItem]:
        for _ in range(self._items_per_pass):
            text = (
                f"{self._rng.choice(_OPENERS)} "
                f"{self._rng.choice(_MIDDLES)}. {self._rng.choice(_CLOSERS)}"
            )
            yield TextItem(
                text=text,
                source="api",
                metadata={"dataset": "synthetic", "lang": "en"},
            )


class JigsawCsvSource:
    """Rows of a Jigsaw Toxic Comment Classification CSV.

    Required columns: `id`, `comment_text`. Label columns, when present and
    all in {0, 1}, become reference labels; the Jigsaw test split marks
    unlabelled rows with -1, so those rows carry no labels.
    """

    def __init__(self, path: Path) -> None:
        self._path = path

    def __iter__(self) -> Iterator[TextItem]:
        with self._path.open(newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            missing = {"id", "comment_text"} - set(reader.fieldnames or ())
            if missing:
                raise ValueError(
                    f"{self._path}: missing column(s) {sorted(missing)}"
                )
            for row in reader:
                item = self._to_item(row)
                if item is not None:
                    yield item

    @staticmethod
    def _to_item(row: dict[str, str]) -> TextItem | None:
        text = (row.get("comment_text") or "").strip()
        if not text:
            return None
        metadata: dict[str, JsonValue] = {
            "dataset": "jigsaw",
            "upstream_id": row.get("id", ""),
        }
        if len(text) > MAX_TEXT_CHARS:
            text = text[:MAX_TEXT_CHARS]
            metadata["truncated"] = True
        return TextItem(
            text=text,
            source="jigsaw",
            metadata=metadata,
            labels=_parse_labels(row),
            taxonomy=JIGSAW_TAXONOMY,
        )


def _parse_labels(row: dict[str, str]) -> dict[str, int] | None:
    labels: dict[str, int] = {}
    for name in JIGSAW_LABELS:
        raw = row.get(name)
        if raw is None or raw.strip() == "":
            continue
        try:
            value = int(raw)
        except ValueError:
            return None
        if value not in (0, 1):
            return None
        labels[name] = value
    return labels or None


# --------------------------------------------------------------------------
# Images
# --------------------------------------------------------------------------


class SyntheticImageSource:
    """Generated PNGs with random shapes and a caption. Always benign."""

    def __init__(self, rng: random.Random, items_per_pass: int = 200) -> None:
        if items_per_pass < 1:
            raise ValueError("items_per_pass must be >= 1")
        self._rng = rng
        self._items_per_pass = items_per_pass
        self._counter = 0

    def __iter__(self) -> Iterator[ImageItem]:
        for _ in range(self._items_per_pass):
            self._counter += 1
            yield self._render(self._counter)

    def _colour(self) -> tuple[int, int, int]:
        return (
            self._rng.randint(0, 255),
            self._rng.randint(0, 255),
            self._rng.randint(0, 255),
        )

    def _render(self, number: int) -> ImageItem:
        rng = self._rng
        width, height = rng.randint(256, 512), rng.randint(256, 512)
        image = Image.new("RGB", (width, height), color=self._colour())
        draw = ImageDraw.Draw(image)
        for _ in range(rng.randint(3, 8)):
            x0, x1 = sorted((rng.randint(0, width), rng.randint(0, width)))
            y0, y1 = sorted((rng.randint(0, height), rng.randint(0, height)))
            shape = rng.choice(("rectangle", "ellipse", "line"))
            if shape == "rectangle":
                draw.rectangle((x0, y0, x1, y1), fill=self._colour())
            elif shape == "ellipse":
                draw.ellipse((x0, y0, x1, y1), fill=self._colour())
            else:
                draw.line((x0, y0, x1, y1), fill=self._colour(), width=4)
        draw.text((8, 8), f"SafeStream synthetic #{number}", fill=(0, 0, 0))

        buffer = io.BytesIO()
        image.save(buffer, format="PNG")
        return ImageItem(
            data=buffer.getvalue(),
            mime_type="image/png",
            extension="png",
            source="image-dataset",
            metadata={
                "dataset": "synthetic",
                "width": width,
                "height": height,
            },
        )


_IMAGE_TYPES = {
    ".jpg": ("image/jpeg", "jpg"),
    ".jpeg": ("image/jpeg", "jpg"),
    ".png": ("image/png", "png"),
    ".webp": ("image/webp", "webp"),
    ".gif": ("image/gif", "gif"),
}


class ImageDirectorySource:
    """Image files under a mounted directory, in sorted path order.

    Files with unknown extensions or above `max_bytes` are skipped.
    """

    def __init__(self, root: Path, max_bytes: int) -> None:
        self._root = root
        self._max_bytes = max_bytes

    def files(self) -> list[Path]:
        if not self._root.is_dir():
            raise FileNotFoundError(f"image directory not found: {self._root}")
        return sorted(
            p
            for p in self._root.rglob("*")
            if p.is_file() and p.suffix.lower() in _IMAGE_TYPES
        )

    def __iter__(self) -> Iterator[ImageItem]:
        for path in self.files():
            size = path.stat().st_size
            if size > self._max_bytes:
                _log.warning(
                    "image_skipped_too_large",
                    path=str(path.relative_to(self._root)),
                    size_bytes=size,
                    max_bytes=self._max_bytes,
                )
                continue
            mime_type, extension = _IMAGE_TYPES[path.suffix.lower()]
            yield ImageItem(
                data=path.read_bytes(),
                mime_type=mime_type,
                extension=extension,
                source="image-dataset",
                metadata={
                    "dataset": "directory",
                    "filename": str(path.relative_to(self._root)),
                },
            )


TextSource = Iterable[TextItem]
ImageSource = Iterable[ImageItem]
