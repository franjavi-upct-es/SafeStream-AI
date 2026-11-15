# ml/tests/conftest.py
"""Tiny models built once per session (no network)."""

import os
from pathlib import Path

import pytest

from safestream_ml.config import ModelsConfig, load_models_config
from safestream_ml.testing import write_tiny_models

os.environ.setdefault("HF_HUB_DISABLE_PROGRESS_BARS", "1")
os.environ.setdefault("TRANSFORMERS_VERBOSITY", "error")


@pytest.fixture(scope="session")
def tiny_root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("models")
    write_tiny_models(root)
    return root


@pytest.fixture(scope="session")
def tiny_config(tiny_root: Path) -> ModelsConfig:
    return load_models_config(tiny_root / "models.yaml")
