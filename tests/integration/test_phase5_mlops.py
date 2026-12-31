# tests/integration/test_phase5_mlops.py
"""Phase 5 exit criteria, models: every result can be traced to exact weights,
models are checked, and the registry's gates hold."""

import asyncio
import json
import re
import uuid
from pathlib import Path
from typing import Any

import pytest
from stack import api_key, env, get_json, http, query, wait_for

from safestream_ml.registry import (
    Gates,
    Registry,
    RegistryError,
    directory_sha256,
    fetch,
    model_name,
)

pytestmark = pytest.mark.integration


def ui(path: str) -> str:
    return f"http://{env('HOST_BIND_ADDRESS')}:{env('UI_HTTP_HOST_PORT')}{path}"


def test_every_stored_result_points_to_a_registered_model() -> None:
    orphans = asyncio.run(
        query(
            "SELECT DISTINCT r.worker, r.model_name, r.model_version"
            " FROM model_results r LEFT JOIN model_versions v"
            "   ON v.worker = r.worker AND v.name = r.model_name"
            "  AND v.version = r.model_version"
            " WHERE v.version IS NULL AND r.produced_at >"
            "   (SELECT min(first_served_at) FROM model_versions)"
        )
    )
    # Results written by earlier tests with made-up models do not count.
    assert [o for o in orphans if o["model_name"] != "it-model"] == []
    versions = asyncio.run(query("SELECT * FROM model_versions"))
    assert {v["worker"] for v in versions} >= {"nlp", "cv", "embedding"}
    for version in versions:
        assert re.match(r"^(hf://|file:///|models:/)", version["uri"])
        assert version["spec"]["uri"] == version["uri"]


def test_ground_truth_reaches_its_table_and_only_there() -> None:
    def stored() -> int:
        [row] = asyncio.run(query("SELECT count(*) AS n FROM ground_truth"))
        return int(row["n"])

    if env("PRODUCER_TEXT_SOURCE") != "jigsaw":
        pytest.skip("ground truth is only produced by labelled sources")
    assert wait_for(lambda: stored() > 10, timeout_s=120)


def test_mlops_jobs_have_not_failed() -> None:
    url = f"http://{env('HOST_BIND_ADDRESS')}:{env('MLOPS_WORKER_HTTP_HOST_PORT')}"
    status, body = get_json(f"{url}/status")
    assert status == 200
    assert body["job_failures"] == {}


def test_model_health_is_served_to_the_ui() -> None:
    key = api_key("it-models", {"read"})

    def health() -> Any:
        status, body, _ = http(
            "GET", ui("/v1/models"), headers={"X-API-Key": key}
        )
        assert status == 200
        seen = {r["worker"] for r in body["reports"]}
        # Images have no labels locally, so the pipeline report is about text.
        return body if seen >= {"nlp", "pipeline"} else None

    interval_s = float(env("MLOPS_INTERVAL_S"))
    body = health()
    if body is None and interval_s > 120:
        pytest.skip(f"models are checked every {interval_s:.0f} s; not yet")
    body = body or wait_for(health, timeout_s=180, every_s=5)
    for report in body["reports"]:
        assert report["recommendation"] in {"none", "investigate", "retrain"}
    pipeline = next(r for r in body["reports"] if r["worker"] == "pipeline")
    matrix = pipeline["evaluation"]["any"]
    assert (
        sum(matrix[k] for k in ("tp", "fp", "fn", "tn"))
        == (pipeline["evaluation"]["labelled"])
        > 0
    )
    assert {m["worker"] for m in body["models"]} >= {"nlp", "cv", "embedding"}


# -- the MLflow registry -----------------------------------------------------------

GATES = Gates(
    min_validation_rows=100,
    min_macro_roc_auc=0.9,
    max_macro_roc_auc_drop=0.01,
)


def fine_tuned(root: Path, name: str, auc: float) -> Path:
    """What a training script leaves behind, with stand-in weights."""
    out = root / name
    out.mkdir()
    (out / "model.safetensors").write_bytes(uuid.uuid4().bytes * 1000)
    (out / "training_report.json").write_text(
        json.dumps(
            {
                "task": "multi_label",
                "base_model": "distilbert/distilbert-base-uncased",
                "max_length": 128,
                "validation_rows": 500,
                "validation": {
                    "macro_roc_auc": auc,
                    "labels": {"toxic": {"recall": 0.8, "roc_auc": auc}},
                },
            }
        )
    )
    return out


def test_registry_round_trip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if "observability" not in env("COMPOSE_PROFILES"):
        pytest.skip("MLflow runs in the observability profile")
    uri = f"http://{env('HOST_BIND_ADDRESS')}:{env('MLFLOW_HOST_PORT')}"
    # A name of its own, so the test never touches a real champion.
    suffix = uuid.uuid4().hex[:8]
    monkeypatch.setattr(
        "safestream_ml.registry.model_name", lambda w: f"it-{w}-{suffix}"
    )
    name = f"it-nlp-{suffix}"
    registry = Registry(uri)

    good = fine_tuned(tmp_path, "good", 0.95)
    first = registry.register("nlp", good)
    passed, _ = registry.promote("nlp", first, GATES)
    assert passed and registry.champion("nlp") == first

    # Above the floor, but clearly worse than what is being served.
    second = registry.register("nlp", fine_tuned(tmp_path, "worse", 0.92))
    passed, results = registry.promote("nlp", second, GATES)
    assert not passed
    assert [r.name for r in results if not r.passed] == ["against_champion"]
    assert registry.champion("nlp") == first

    entry = registry.spec_entry("nlp", first)
    assert entry["uri"] == f"models:/{name}/{first}"
    assert entry["revision"] == directory_sha256(good)
    assert entry["max_length"] == 128

    cache = tmp_path / "cache"
    served = fetch(entry["uri"], entry["revision"], cache, uri)
    weights = "model.safetensors"
    assert (served / weights).read_bytes() == (good / weights).read_bytes()
    with pytest.raises(RegistryError, match="refusing"):
        fetch(f"models:/{name}/{second}", entry["revision"], cache, uri)
    assert model_name("nlp") == "safestream-nlp"  # this module's own import
