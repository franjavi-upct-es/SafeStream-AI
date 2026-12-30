# ml/safestream_ml/registry.py
"""MLflow model registry: register, gate, promote, serve (ADR-0021).

    python -m safestream_ml.registry register --worker nlp --model-dir data/models/nlp-v2
    python -m safestream_ml.registry promote  --worker nlp --version 3
    python -m safestream_ml.registry list     --worker nlp

`register` uploads a directory written by the fine-tuning scripts, together
with its `training_report.json`, and marks it `candidate`. `promote` checks
the gates in `shared/config/promotion.yaml`; only if every gate passes does
the version become `champion`, and it prints the `models.yaml` entry that
serves it.

Promoting deploys nothing. A worker serves what `models.yaml` names, an exact
version pinned by the SHA-256 of its files, so a change goes through review
like any other, and somebody who can write to the registry still cannot swap
the weights behind a running deployment.

`MLFLOW_TRACKING_URI` names the server (rule 1).
"""

import argparse
import hashlib
import json
import os
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field

REPORT = "training_report.json"
ARTIFACT_PATH = "model"
TAG_SHA256 = "safestream.sha256"
TAG_WORKER = "safestream.worker"
CANDIDATE = "candidate"
CHAMPION = "champion"
_MODEL_URI = re.compile(r"^models:/(?P<name>[\w.-]+)/(?P<version>[1-9]\d*)$")

GatedWorker = Literal["nlp", "cv"]


class RegistryError(RuntimeError):
    """The registry holds something other than what was asked for."""


def model_name(worker: str) -> str:
    return f"safestream-{worker}"


def parse_uri(uri: str) -> tuple[str, str]:
    """`models:/<name>/<version>`; aliases are refused, they can move."""
    match = _MODEL_URI.match(uri)
    if match is None:
        raise ValueError(f"not a pinned registry URI: {uri!r}")
    return match["name"], match["version"]


def directory_sha256(root: Path) -> str:
    """Digest of every file under `root`, by relative path and content."""
    digest = hashlib.sha256()
    files = sorted(p for p in root.rglob("*") if p.is_file())
    if not files:
        raise RegistryError(f"{root} has no files")
    for path in files:
        digest.update(path.relative_to(root).as_posix().encode() + b"\0")
        with path.open("rb") as handle:
            digest.update(hashlib.file_digest(handle, "sha256").digest())
    return digest.hexdigest()


# -- promotion gates ----------------------------------------------------------


class Gates(BaseModel):
    """What a candidate must show before it may be served."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    min_validation_rows: int = Field(ge=1)
    min_macro_roc_auc: float = Field(ge=0.5, le=1)
    # How far below the champion a candidate may score, to absorb noise.
    max_macro_roc_auc_drop: float = Field(ge=0, le=0.5)
    # category -> lowest acceptable recall
    min_recall: dict[str, float] = Field(default_factory=dict)


def load_gates(path: Path, worker: str) -> Gates:
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if worker not in data:
        raise ValueError(f"{path} has no gates for {worker!r}")
    return Gates.model_validate(data[worker])


@dataclass(frozen=True, slots=True)
class GateResult:
    name: str
    passed: bool
    detail: str


def validation_rows(report: Mapping[str, Any]) -> int:
    return int(
        report.get("validation_rows") or report.get("validation_images") or 0
    )


def check_gates(
    gates: Gates,
    candidate: Mapping[str, Any],
    champion: Mapping[str, Any] | None,
) -> list[GateResult]:
    """Every gate, with its evidence. A metric that is missing fails."""
    validation = candidate.get("validation") or {}
    labels = validation.get("labels") or {}
    rows = validation_rows(candidate)
    auc = validation.get("macro_roc_auc")

    def shown(value: float | None) -> str:
        return "not measured" if value is None else f"{value:.4f}"

    results = [
        GateResult(
            "validation_rows",
            rows >= gates.min_validation_rows,
            f"{rows} (needs {gates.min_validation_rows})",
        ),
        GateResult(
            "macro_roc_auc",
            auc is not None and auc >= gates.min_macro_roc_auc,
            f"{shown(auc)} (needs {gates.min_macro_roc_auc:.4f})",
        ),
    ]
    for category, floor in sorted(gates.min_recall.items()):
        recall = (labels.get(category) or {}).get("recall")
        results.append(
            GateResult(
                f"recall:{category}",
                recall is not None and recall >= floor,
                f"{shown(recall)} (needs {floor:.4f})",
            )
        )
    if champion is not None:
        reference = (champion.get("validation") or {}).get("macro_roc_auc")
        if reference is not None:
            floor = reference - gates.max_macro_roc_auc_drop
            results.append(
                GateResult(
                    "against_champion",
                    auc is not None and auc >= floor,
                    f"{shown(auc)} (champion {reference:.4f}, "
                    f"needs {floor:.4f})",
                )
            )
    return results


# -- the registry -------------------------------------------------------------


class Registry:
    def __init__(self, tracking_uri: str) -> None:
        # Imported here: only the CLI and workers serving `models:/` need it.
        import mlflow
        from mlflow.tracking import MlflowClient

        mlflow.set_tracking_uri(tracking_uri)
        self._client = MlflowClient(tracking_uri)

    def register(self, worker: GatedWorker, model_dir: Path) -> str:
        """Upload a fine-tuned model; returns its registry version."""
        from mlflow.exceptions import MlflowException

        report_path = model_dir / REPORT
        if not report_path.is_file():
            raise RegistryError(
                f"{model_dir} has no {REPORT}; register the output of "
                "safestream_ml.training"
            )
        report = json.loads(report_path.read_text(encoding="utf-8"))
        digest = directory_sha256(model_dir)
        name = model_name(worker)
        client = self._client

        experiment = client.get_experiment_by_name(name)
        experiment_id = (
            experiment.experiment_id
            if experiment is not None
            else client.create_experiment(name)
        )
        run = client.create_run(experiment_id, run_name=model_dir.name)
        run_id = run.info.run_id
        for key in (
            "base_model", "base_revision", "epochs", "batch_size",
            "learning_rate", "max_length", "seed", "train_rows",
            "train_images",
        ):  # fmt: skip
            if report.get(key) is not None:
                client.log_param(run_id, key, report[key])
        for key, value in _metrics(report).items():
            client.log_metric(run_id, key, value)
        client.log_artifacts(run_id, str(model_dir), ARTIFACT_PATH)
        client.set_terminated(run_id)

        try:
            client.create_registered_model(name)
        except MlflowException as exc:
            if exc.error_code != "RESOURCE_ALREADY_EXISTS":
                raise
        version = client.create_model_version(
            name,
            source=f"{run.info.artifact_uri}/{ARTIFACT_PATH}",
            run_id=run_id,
            tags={TAG_SHA256: digest, TAG_WORKER: worker},
        )
        client.set_registered_model_alias(name, CANDIDATE, version.version)
        return str(version.version)

    def report(self, worker: str, version: str) -> dict[str, Any]:
        from mlflow.artifacts import download_artifacts

        mv = self._client.get_model_version(model_name(worker), version)
        path = download_artifacts(artifact_uri=f"{mv.source}/{REPORT}")
        loaded: dict[str, Any] = json.loads(
            Path(path).read_text(encoding="utf-8")
        )
        return loaded

    def champion(self, worker: str) -> str | None:
        from mlflow.exceptions import MlflowException

        try:
            mv = self._client.get_model_version_by_alias(
                model_name(worker), CHAMPION
            )
        except MlflowException:
            return None
        return str(mv.version)

    def promote(
        self, worker: GatedWorker, version: str, gates: Gates
    ) -> tuple[bool, list[GateResult]]:
        """Make `version` the champion if it passes every gate."""
        current = self.champion(worker)
        champion = (
            self.report(worker, current)
            if current is not None and current != version
            else None
        )
        results = check_gates(gates, self.report(worker, version), champion)
        passed = all(r.passed for r in results)
        name = model_name(worker)
        self._client.set_model_version_tag(
            name,
            version,
            "safestream.gates",
            json.dumps([{"gate": r.name, "passed": r.passed} for r in results]),
        )
        if passed:
            self._client.set_registered_model_alias(name, CHAMPION, version)
        return passed, results

    def spec_entry(self, worker: GatedWorker, version: str) -> dict[str, Any]:
        """The models.yaml entry that serves a version."""
        name = model_name(worker)
        mv = self._client.get_model_version(name, version)
        report = self.report(worker, version)
        entry: dict[str, Any] = {
            "name": name,
            "uri": f"models:/{name}/{version}",
            "revision": mv.tags[TAG_SHA256],
            "version": f"mlflow-{version}",
            "task": report["task"],
        }
        if report.get("max_length"):
            entry["max_length"] = report["max_length"]
        return entry

    def versions(self, worker: str) -> list[dict[str, Any]]:
        name = model_name(worker)
        found = self._client.search_model_versions(f"name = '{name}'")
        champion = self.champion(worker)
        return [
            {
                "version": str(mv.version),
                "champion": str(mv.version) == champion,
                "run_id": mv.run_id,
                "sha256": mv.tags.get(TAG_SHA256),
            }
            for mv in sorted(found, key=lambda v: int(v.version))
        ]


def _metrics(report: Mapping[str, Any]) -> dict[str, float]:
    validation = report.get("validation") or {}
    out: dict[str, float] = {}
    for key in ("macro_roc_auc", "accuracy"):
        if validation.get(key) is not None:
            out[key] = float(validation[key])
    if report.get("final_train_loss") is not None:
        out["final_train_loss"] = float(report["final_train_loss"])
    out["validation_rows"] = float(validation_rows(report))
    for label, values in (validation.get("labels") or {}).items():
        for metric in ("roc_auc", "precision", "recall", "f1"):
            if values.get(metric) is not None:
                out[f"{metric}.{label}"] = float(values[metric])
    return out


def fetch(uri: str, sha256: str, cache_dir: Path, tracking_uri: str) -> Path:
    """Download a pinned registry version once, and verify it every time."""
    name, version = parse_uri(uri)
    target = cache_dir / name / version
    if not target.is_dir():
        import mlflow
        from mlflow.artifacts import download_artifacts
        from mlflow.tracking import MlflowClient

        mlflow.set_tracking_uri(tracking_uri)
        source = MlflowClient(tracking_uri).get_model_version(name, version)
        staging = cache_dir / name / f".{version}.partial"
        staging.mkdir(parents=True, exist_ok=True)
        downloaded = Path(
            download_artifacts(
                artifact_uri=str(source.source), dst_path=str(staging)
            )
        )
        downloaded.rename(target)
    actual = directory_sha256(target)
    if actual != sha256:
        raise RegistryError(
            f"{uri} has sha256 {actual}, but models.yaml pins {sha256}; "
            "refusing to serve it"
        )
    return target


# -- command line -------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m safestream_ml.registry")
    sub = parser.add_subparsers(dest="command", required=True)
    register = sub.add_parser("register", help="upload a fine-tuned model")
    register.add_argument("--model-dir", type=Path, required=True)
    promote = sub.add_parser("promote", help="check gates, set the champion")
    promote.add_argument("--version", required=True)
    promote.add_argument(
        "--gates", type=Path, default=Path("shared/config/promotion.yaml")
    )
    listing = sub.add_parser("list", help="versions of a worker's model")
    for command in (register, promote, listing):
        command.add_argument("--worker", choices=("nlp", "cv"), required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI")
    if not tracking_uri:
        print("MLFLOW_TRACKING_URI is not set", file=sys.stderr)
        return 2
    try:
        registry = Registry(tracking_uri)
        if args.command == "register":
            version = registry.register(args.worker, args.model_dir)
            print(f"registered {model_name(args.worker)} version {version}")
            return 0
        if args.command == "list":
            for row in registry.versions(args.worker):
                mark = "champion" if row["champion"] else ""
                print(f"{row['version']:>4}  {row['run_id']}  {mark}")
            return 0
        gates = load_gates(args.gates, args.worker)
        passed, results = registry.promote(args.worker, args.version, gates)
        for r in results:
            print(f"{'pass' if r.passed else 'FAIL'}  {r.name}: {r.detail}")
        if not passed:
            print("not promoted")
            return 1
        entry = registry.spec_entry(args.worker, args.version)
        print(
            "\npromoted. To serve it, put this in shared/config/models.yaml:\n"
        )
        print(yaml.safe_dump({args.worker: entry}, sort_keys=False).rstrip())
        return 0
    except (RegistryError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
