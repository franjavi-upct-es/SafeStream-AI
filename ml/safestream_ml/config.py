# ml/safestream_ml/config.py
"""`models.yaml`: the model each worker serves (ADR-0013).

Workers never hard-code a model (rule 1); they read the file named by
`MODELS_CONFIG_PATH`. Hub models must pin a commit revision so a deployment is
reproducible and the recorded `model.version` means something.
"""

import re
from pathlib import Path
from typing import Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

Task = Literal["multi_label", "single_label", "embedding"]
WorkerName = Literal["nlp", "cv", "embedding"]

_URI = re.compile(r"^(hf://[A-Za-z0-9][\w.-]*/[\w.-]+|file:///.+)$")
_CATEGORY = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


class ModelSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str = Field(
        min_length=1,
        max_length=256,
        description="Registry name recorded in results",
    )
    uri: str = Field(
        description="hf://<org>/<repo> or file:///<absolute path>"
    )
    revision: str | None = Field(
        default=None, description="Hub commit SHA; required for hf:// URIs"
    )
    version: str | None = Field(
        default=None,
        max_length=64,
        description="Recorded model version; defaults to the short revision",
    )
    task: Task
    max_length: int = Field(
        default=256, ge=8, le=4096, description="Text models only"
    )
    dimension: int | None = Field(
        default=None,
        ge=1,
        le=65536,
        description="Embedding models only: expected vector size, checked at load",
    )
    label_map: dict[str, str] = Field(
        default_factory=dict, description="Model label -> SafeStream category"
    )
    ignore_labels: list[str] = Field(
        default_factory=list,
        description="Model labels that are not moderation categories (e.g. 'normal')",
    )

    @model_validator(mode="after")
    def _check(self) -> Self:
        if not _URI.match(self.uri):
            raise ValueError(
                f"uri must be hf://org/repo or file:///path, got {self.uri!r}"
            )
        if self.uri.startswith("hf://") and not (
            self.revision and re.fullmatch(r"[0-9a-f]{7,40}", self.revision)
        ):
            raise ValueError(
                f"{self.name}: hf:// models must pin a commit SHA revision"
            )
        if self.task == "embedding" and (self.label_map or self.ignore_labels):
            raise ValueError(
                f"{self.name}: embedding models have no labels to map or ignore"
            )
        if self.task != "embedding" and self.dimension is not None:
            raise ValueError(
                f"{self.name}: `dimension` is for embedding models"
            )
        bad = [c for c in self.label_map.values() if not _CATEGORY.match(c)]
        if bad:
            raise ValueError(
                f"{self.name}: label_map targets must be snake_case: {bad}"
            )
        return self

    @property
    def model_version(self) -> str:
        if self.version:
            return self.version
        if self.revision:
            return self.revision[:12]
        return "local"


class ModelsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    nlp: ModelSpec | None = None
    cv: ModelSpec | None = None
    embedding: ModelSpec | None = None

    @model_validator(mode="after")
    def _tasks_match_workers(self) -> Self:
        for worker in ("nlp", "cv", "embedding"):
            spec = getattr(self, worker)
            if spec is None:
                continue
            is_embedding = spec.task == "embedding"
            if is_embedding != (worker == "embedding"):
                raise ValueError(
                    f"`{worker}` entry has task {spec.task!r}, which that worker "
                    "cannot serve"
                )
        return self

    def require(self, worker: WorkerName) -> ModelSpec:
        spec = getattr(self, worker)
        if spec is None:
            raise ValueError(f"models config has no `{worker}` entry")
        assert isinstance(spec, ModelSpec)
        return spec


def load_models_config(path: Path) -> ModelsConfig:
    with path.open(encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}
    return ModelsConfig.model_validate(data)


def category_for(label: str, spec: ModelSpec) -> str | None:
    """SafeStream category for a model label, or None if ignored.

    Explicit `label_map` entries win; otherwise the label is normalised to
    snake_case ("Identity Hate" -> "identity_hate").
    """
    if label in spec.ignore_labels:
        return None
    if label in spec.label_map:
        return spec.label_map[label]
    category = re.sub(r"[^a-z0-9]+", "_", label.strip().lower()).strip("_")
    if not _CATEGORY.match(category):
        raise ValueError(
            f"{spec.name}: label {label!r} has no valid category; add it to label_map"
        )
    return category
