# ml/tests/test_ml_config.py
"""models.yaml validation, label mapping and source resolution."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from safestream_ml.config import ModelSpec, category_for, load_models_config
from safestream_ml.inference.labels import category_index
from safestream_ml.loading import resolve

REPO_CONFIG = (
    Path(__file__).resolve().parents[2] / "shared" / "config" / "models.yaml"
)
SHA = "4d6c22e74ba2fdd26bc4f7238f50766b045a0d94"


def spec(**overrides: object) -> ModelSpec:
    base: dict[str, object] = {
        "name": "m",
        "uri": "hf://org/model",
        "revision": SHA,
        "task": "multi_label",
    }
    return ModelSpec(**{**base, **overrides})  # type: ignore[arg-type]


def test_repository_models_yaml_is_valid_and_pinned() -> None:
    config = load_models_config(REPO_CONFIG)
    nlp, cv = config.require("nlp"), config.require("cv")
    assert nlp.uri == "hf://unitary/toxic-bert" and nlp.task == "multi_label"
    assert cv.task == "single_label" and cv.ignore_labels == ["normal"]
    embedding = config.require("embedding")
    assert embedding.task == "embedding" and embedding.dimension == 384
    for model in (nlp, cv, embedding):
        assert model.revision and len(model.revision) == 40


def test_hub_models_must_pin_a_commit() -> None:
    with pytest.raises(ValidationError, match="pin a commit"):
        spec(revision=None)
    with pytest.raises(ValidationError, match="pin a commit"):
        spec(revision="main")


@pytest.mark.parametrize(
    "uri", ["s3://bucket/model", "file://relative", "hf://only-org", "/abs"]
)
def test_unsupported_uris_are_rejected(uri: str) -> None:
    with pytest.raises(ValidationError, match="uri"):
        spec(uri=uri)


def test_local_models_need_no_revision() -> None:
    local = spec(uri="file:///models/nlp", revision=None, version="ft-3")
    assert local.model_version == "ft-3"
    assert spec(uri="file:///m", revision=None).model_version == "local"
    assert spec().model_version == SHA[:12]


def test_resolve_hub_and_local_sources() -> None:
    hub = resolve(spec())
    assert hub.name_or_path == "org/model"
    assert hub.kwargs() == {"local_files_only": False, "revision": SHA}
    local = resolve(spec(uri="file:///models/nlp", revision=None))
    assert local.name_or_path == "/models/nlp"
    assert local.kwargs() == {"local_files_only": True}


def test_label_mapping_rules() -> None:
    s = spec(label_map={"LABEL_1": "hate"}, ignore_labels=["normal"])
    assert category_for("normal", s) is None
    assert category_for("LABEL_1", s) == "hate"
    assert category_for("Identity Hate", s) == "identity_hate"
    with pytest.raises(ValueError, match="label_map"):
        category_for("!!!", s)


def test_label_map_targets_must_be_categories() -> None:
    with pytest.raises(ValidationError, match="snake_case"):
        spec(label_map={"x": "Not Valid"})


def test_category_index_validates_the_model_labels() -> None:
    assert category_index(
        {0: "normal", 1: "nsfw"}, spec(ignore_labels=["normal"])
    ) == [(1, "nsfw")]
    with pytest.raises(ValueError, match="both map"):
        category_index({0: "Toxic", 1: "toxic"}, spec())
    with pytest.raises(ValueError, match="every label is ignored"):
        category_index({0: "normal"}, spec(ignore_labels=["normal"]))
    with pytest.raises(ValueError, match="lacks"):
        category_index({0: "toxic"}, spec(ignore_labels=["normal"]))


def test_models_config_requires_the_requested_worker(tmp_path: Path) -> None:
    path = tmp_path / "models.yaml"
    path.write_text("nlp:\n  name: x\n  uri: file:///m\n  task: multi_label\n")
    config = load_models_config(path)
    with pytest.raises(ValueError, match="no `cv` entry"):
        config.require("cv")


def test_unknown_config_keys_are_rejected(tmp_path: Path) -> None:
    path = tmp_path / "models.yaml"
    path.write_text(
        "nlp:\n  name: x\n  uri: file:///m\n  task: multi_label\n  thresold: 0.5\n"
    )
    with pytest.raises(ValidationError):
        load_models_config(path)


def test_embedding_specs_take_a_dimension_and_no_labels() -> None:
    assert spec(task="embedding", dimension=384).dimension == 384
    with pytest.raises(ValidationError, match="no labels"):
        spec(task="embedding", ignore_labels=["normal"])
    with pytest.raises(ValidationError, match="for embedding models"):
        spec(dimension=384)


@pytest.mark.parametrize(
    ("worker", "task"),
    [("nlp", "embedding"), ("embedding", "multi_label")],
)
def test_each_worker_entry_needs_a_task_it_can_serve(
    tmp_path: Path, worker: str, task: str
) -> None:
    path = tmp_path / "models.yaml"
    path.write_text(
        f"{worker}:\n  name: x\n  uri: file:///m\n  task: {task}\n"
    )
    with pytest.raises(ValidationError, match="cannot serve"):
        load_models_config(path)
