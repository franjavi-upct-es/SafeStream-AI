# ml/tests/test_registry.py
"""Promotion gates and pinning. The MLflow round trip itself is covered by
tests/integration/test_phase5_mlops.py against a real server."""

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from safestream_ml.config import ModelSpec
from safestream_ml.registry import (
    Gates,
    RegistryError,
    check_gates,
    directory_sha256,
    fetch,
    load_gates,
    main,
    parse_uri,
)

CONFIG = Path(__file__).resolve().parents[2] / "shared/config/promotion.yaml"
GATES = Gates(
    min_validation_rows=100,
    min_macro_roc_auc=0.9,
    max_macro_roc_auc_drop=0.01,
    min_recall={"toxic": 0.6},
)


def report(auc: float | None, *, recall: float = 0.8, rows: int = 500) -> Any:
    return {
        "validation_rows": rows,
        "validation": {
            "macro_roc_auc": auc,
            "labels": {"toxic": {"recall": recall}},
        },
    }


def failed(candidate: Any, champion: Any = None) -> set[str]:
    return {
        r.name for r in check_gates(GATES, candidate, champion) if not r.passed
    }


def test_gates() -> None:
    assert failed(report(0.95)) == set()
    assert failed(report(0.89)) == {"macro_roc_auc"}
    assert failed(report(0.95, recall=0.5)) == {"recall:toxic"}
    assert failed(report(0.95, rows=20)) == {"validation_rows"}
    assert failed(report(0.945), report(0.95)) == set()  # within tolerance
    assert failed(report(0.93), report(0.95)) == {"against_champion"}


def test_a_missing_metric_never_passes() -> None:
    assert failed(report(None), report(0.95)) == {
        "macro_roc_auc",
        "against_champion",
    }
    assert failed({}) == {"validation_rows", "macro_roc_auc", "recall:toxic"}


def test_repository_gates_are_valid() -> None:
    for worker in ("nlp", "cv"):
        assert load_gates(CONFIG, worker).min_macro_roc_auc >= 0.9
    with pytest.raises(ValueError, match="no gates"):
        load_gates(CONFIG, "embedding")


@pytest.mark.parametrize(
    "uri",
    ["models:/m/champion", "models:/m@champion", "models:/m/0", "hf://a/b"],
)
def test_only_exact_versions_can_be_served(uri: str) -> None:
    with pytest.raises(ValueError):
        parse_uri(uri)


def test_registry_entries_must_pin_the_digest() -> None:
    base: dict[str, Any] = {
        "name": "m",
        "uri": "models:/safestream-nlp/3",
        "task": "multi_label",
    }
    with pytest.raises(ValidationError, match="SHA-256"):
        ModelSpec(**base)
    assert ModelSpec(**base, revision="a" * 64).model_version == "a" * 12
    assert parse_uri(base["uri"]) == ("safestream-nlp", "3")


def test_tampered_weights_are_refused(tmp_path: Path) -> None:
    cached = tmp_path / "m" / "1"
    cached.mkdir(parents=True)
    (cached / "weights").write_bytes(b"good")
    pinned = directory_sha256(cached)
    assert fetch("models:/m/1", pinned, tmp_path, "unused") == cached
    (cached / "weights").write_bytes(b"evil")
    with pytest.raises(RegistryError, match="refusing"):
        fetch("models:/m/1", pinned, tmp_path, "unused")


def test_digest_covers_names_and_content(tmp_path: Path) -> None:
    digests = set()
    for name, content in (("a", b"1"), ("b", b"1"), ("a", b"2")):
        root = tmp_path / f"{name}-{content.decode()}"
        root.mkdir()
        (root / name).write_bytes(content)
        digests.add(directory_sha256(root))
    assert len(digests) == 3
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(RegistryError):
        directory_sha256(empty)


def test_identity_changes_with_anything_that_shapes_the_output() -> None:
    base: dict[str, Any] = {
        "name": "m",
        "uri": "file:///m",
        "task": "multi_label",
        "version": "1",
    }
    first = ModelSpec(**base).identity()[0]
    assert first == ModelSpec(**base).identity()[0]
    assert first != ModelSpec(**base, max_length=64).identity()[0]


def test_cli_needs_a_server(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    assert main(["list", "--worker", "nlp"]) == 2
    assert "MLFLOW_TRACKING_URI" in capsys.readouterr().err
