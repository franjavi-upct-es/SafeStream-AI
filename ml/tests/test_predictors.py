# ml/tests/test_predictors.py
"""Text and image predictors on tiny models: shapes, ranges, preprocessing."""

import io
import math

import pytest
from PIL import Image

from safestream_ml.config import ModelsConfig
from safestream_ml.inference.cv_predictor import (
    ImageClassifier,
    InvalidImage,
    decode_image,
)
from safestream_ml.inference.embedding_predictor import (
    EmbeddingDimensionMismatch,
    TextEmbedder,
)
from safestream_ml.inference.nlp_predictor import TextClassifier
from safestream_ml.testing import JIGSAW_LABELS, TINY_EMBEDDING_DIMENSION


@pytest.fixture(scope="module")
def text_model(tiny_config: ModelsConfig) -> TextClassifier:
    return TextClassifier.load(tiny_config.require("nlp"))


@pytest.fixture(scope="module")
def image_model(tiny_config: ModelsConfig) -> ImageClassifier:
    return ImageClassifier.load(tiny_config.require("cv"))


def png(size: tuple[int, int], mode: str = "RGB") -> bytes:
    buffer = io.BytesIO()
    Image.new(mode, size).save(buffer, format="PNG")
    return buffer.getvalue()


# -- text -------------------------------------------------------------------


def test_text_scores_cover_every_label_as_probabilities(
    text_model: TextClassifier,
) -> None:
    [scores] = text_model.predict(["hello world"])
    assert list(scores) == list(JIGSAW_LABELS)
    assert all(0.0 <= v <= 1.0 for v in scores.values())


def test_multi_label_uses_independent_sigmoids(
    text_model: TextClassifier,
) -> None:
    [scores] = text_model.predict(["you are an idiot"])
    assert sum(scores.values()) != pytest.approx(1.0, abs=1e-3)


def test_text_batches_are_order_preserving_and_deterministic(
    text_model: TextClassifier,
) -> None:
    texts = ["hello world", "great photo of the harbour", "you are an idiot"]
    batch = text_model.predict(texts)
    singles = [text_model.predict([t])[0] for t in texts]
    for a, b in zip(batch, singles, strict=True):
        assert a == pytest.approx(b, abs=1e-4)
    assert text_model.predict(texts) == batch


def test_long_texts_are_truncated_not_rejected(
    text_model: TextClassifier,
) -> None:
    [scores] = text_model.predict(["hello " * 5_000])
    assert len(scores) == len(JIGSAW_LABELS)


def test_empty_batch(text_model: TextClassifier) -> None:
    assert text_model.predict([]) == []


# -- images ------------------------------------------------------------------


def test_single_label_ignores_benign_classes(
    image_model: ImageClassifier,
) -> None:
    assert image_model.categories == ["nsfw"]
    [scores] = image_model.predict([decode_image(png((64, 48)))])
    assert list(scores) == ["nsfw"]
    assert 0.0 <= scores["nsfw"] <= 1.0


def test_images_of_any_size_and_mode_are_accepted(
    image_model: ImageClassifier,
) -> None:
    images = [
        decode_image(png((5, 400), "L")),
        decode_image(png((300, 300), "RGBA")),
    ]
    assert len(image_model.predict(images)) == 2
    assert all(img.mode == "RGB" for img in images)


def test_decode_rejects_garbage() -> None:
    with pytest.raises(InvalidImage, match="undecodable"):
        decode_image(b"definitely not an image")


def test_decode_rejects_truncated_files() -> None:
    with pytest.raises(InvalidImage):
        decode_image(png((64, 64))[:60])


def test_decode_rejects_decompression_bombs() -> None:
    with pytest.raises(InvalidImage, match="exceeds"):
        decode_image(png((200, 200)), max_pixels=10_000)


def test_empty_image_batch(image_model: ImageClassifier) -> None:
    assert image_model.predict([]) == []


def test_warm_up_runs_without_input(
    text_model: TextClassifier, image_model: ImageClassifier
) -> None:
    text_model.warm_up()
    image_model.warm_up()


def test_library_logs_only_reach_the_root_logger(
    text_model: TextClassifier,
) -> None:
    import logging

    for name in ("huggingface_hub", "transformers"):
        library = logging.getLogger(name)
        # pytest adds its own capture handlers; the libraries' raw stderr
        # StreamHandlers must be gone.
        assert not [
            h for h in library.handlers if type(h) is logging.StreamHandler
        ], name
        assert library.propagate is True


# -- embeddings ------------------------------------------------------------------


@pytest.fixture(scope="module")
def embedder(tiny_config: ModelsConfig) -> TextEmbedder:
    return TextEmbedder.load(tiny_config.require("embedding"))


def test_embeddings_are_unit_vectors_of_the_declared_dimension(
    embedder: TextEmbedder,
) -> None:
    vectors = embedder.embed(["hello world", "you are an idiot"])
    assert embedder.dimension == TINY_EMBEDDING_DIMENSION
    assert [len(v) for v in vectors] == [TINY_EMBEDDING_DIMENSION] * 2
    for vector in vectors:
        assert math.fsum(x * x for x in vector) == pytest.approx(1.0, abs=1e-5)


def test_identical_texts_embed_identically_and_batching_is_stable(
    embedder: TextEmbedder,
) -> None:
    texts = ["hello world", "great photo of the harbour", "hello world"]
    batch = embedder.embed(texts)
    singles = [embedder.embed([t])[0] for t in texts]
    for a, b in zip(batch, singles, strict=True):
        assert a == pytest.approx(b, abs=1e-5)
    assert batch[0] == pytest.approx(batch[2], abs=1e-6)
    assert embedder.embed([]) == []


def test_dimension_mismatch_is_rejected(tiny_config: ModelsConfig) -> None:
    spec = tiny_config.require("embedding").model_copy(
        update={"dimension": 384}
    )
    with pytest.raises(EmbeddingDimensionMismatch, match="384"):
        TextEmbedder.load(spec)


# -- explanations (occlusion) -------------------------------------------------


def test_explanations_cover_each_word_with_character_offsets(
    tiny_config: ModelsConfig,
) -> None:
    classifier = TextClassifier.load(tiny_config.require("nlp"))
    text = "you are  an idiot!"
    explanation = classifier.explain(text)
    assert explanation.category in JIGSAW_LABELS
    assert [text[s.start : s.end] for s in explanation.spans] == [
        "you",
        "are",
        "an",
        "idiot!",
    ]
    assert explanation.truncated is False
    [scores] = classifier.predict([text])
    assert explanation.score == pytest.approx(scores[explanation.category])
    # The default category is the highest-scoring one.
    assert scores[explanation.category] == max(scores.values())


def test_a_word_weight_is_the_score_drop_when_it_is_removed(
    tiny_config: ModelsConfig,
) -> None:
    classifier = TextClassifier.load(tiny_config.require("nlp"))
    explanation = classifier.explain("hello world", category="toxic")
    [full] = classifier.predict(["hello world"])
    [without_hello] = classifier.predict(["world"])
    assert explanation.spans[0].weight == pytest.approx(
        full["toxic"] - without_hello["toxic"], abs=1e-5
    )


def test_long_texts_are_truncated_and_unknown_categories_rejected(
    tiny_config: ModelsConfig,
) -> None:
    classifier = TextClassifier.load(tiny_config.require("nlp"))
    explanation = classifier.explain(
        " ".join(["word"] * 10), max_words=3, batch_size=2
    )
    assert len(explanation.spans) == 3 and explanation.truncated is True
    assert classifier.explain("single").spans[0].end == len("single")
    with pytest.raises(ValueError, match="unknown category"):
        classifier.explain("x", category="nope")
