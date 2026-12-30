# ml/safestream_ml/loading.py
"""Resolve a `ModelSpec` into `from_pretrained` arguments.

* `hf://org/repo` + revision: downloaded once into the Hugging Face cache
  (`HF_HOME`, a Docker volume in Compose) and reused afterwards.
* `file:///path`: a directory produced by `save_pretrained` (e.g. by the
  fine-tuning scripts), mounted read-only; never touches the network.

* `models:/name/version` + sha256: downloaded once from the MLflow registry
  (`MLFLOW_TRACKING_URI`) and checked against the pinned digest at every start.
"""

import logging
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from safestream_ml.config import ModelSpec


@dataclass(frozen=True, slots=True)
class PretrainedSource:
    name_or_path: str
    revision: str | None
    local_files_only: bool

    def kwargs(self) -> dict[str, Any]:
        out: dict[str, Any] = {"local_files_only": self.local_files_only}
        if self.revision:
            out["revision"] = self.revision
        return out


def resolve(spec: ModelSpec) -> PretrainedSource:
    if spec.uri.startswith("hf://"):
        return PretrainedSource(
            name_or_path=spec.uri.removeprefix("hf://"),
            revision=spec.revision,
            local_files_only=False,
        )
    if spec.uri.startswith("models:/"):
        return PretrainedSource(
            name_or_path=str(_fetch_from_registry(spec)),
            revision=None,
            local_files_only=True,
        )
    return PretrainedSource(
        name_or_path=spec.uri.removeprefix("file://"),
        revision=None,
        local_files_only=True,
    )


def _fetch_from_registry(spec: ModelSpec) -> Path:
    from safestream_ml.registry import fetch

    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI")
    cache = os.environ.get("HF_HOME")
    if not tracking_uri or not cache:
        raise RuntimeError(
            f"{spec.uri} needs MLFLOW_TRACKING_URI (the registyr) and "
            "HF_HOME (the model cache)"
        )
    assert spec.revision is not None  # enforced by ModelSpec
    return fetch(spec.uri, spec.revision, Path(cache) / "mlflow", tracking_uri)


def make_world_readable(model_dir: Path) -> None:
    """Grant read access on a saved model to every user.

    safetensors writes weights with mode 0600, but the workers run as a
    non-root user and mount models read-only; without this, loading fails
    with a misleading "No such file or directory". Call after every
    `save_pretrained` whose output a container will serve.
    """
    for path in [model_dir, *model_dir.rglob("*")]:
        extra = stat.S_IRGRP | stat.S_IROTH
        if path.is_dir():
            extra |= stat.S_IXGRP | stat.S_IXOTH
        path.chmod(path.stat().st_mode | extra)


def route_library_logs_to_root() -> None:
    """Send transformers / huggingface_hub logs only through the root logger.

    Both libraries attach their own stderr handler, so every record would be
    printed twice: once raw and once as JSON via propagation (rule 10 wants
    JSON only). Idempotent; call ofter the libraries are imported.
    """
    from transformers.utils import logging as transformers_logging

    transformers_logging.disable_default_handler()
    transformers_logging.enable_propagation()
    hub_root = logging.getLogger("huggingface_hub")
    for handler in list(hub_root.handlers):
        hub_root.removeHandler(handler)
    hub_root.propagate = True
