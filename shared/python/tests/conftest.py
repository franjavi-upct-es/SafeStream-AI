# shared/python/tests/conftest.py
"""Fixtures shared by the safestream_common test suite."""

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter,
)

from safestream_common.schemas import schemas_dir

EXAMPLES = schemas_dir() / "examples"


def load_example(schema: str, kind: str, name: str) -> dict[str, Any]:
    path = EXAMPLES / schema / kind / f"{name}.json"
    data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return data


def all_examples() -> list[tuple[str, str, Path]]:
    """(schema, kind, path) for every fixture file."""
    return [
        (path.parts[-3], path.parts[-2], path)
        for path in sorted(EXAMPLES.glob("*/*/*.json"))
    ]


@pytest.fixture
def span_exporter() -> InMemorySpanExporter:
    return InMemorySpanExporter()


@pytest.fixture
def tracer_provider(
    span_exporter: InMemorySpanExporter,
) -> Iterator[TracerProvider]:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(span_exporter))
    yield provider
    provider.shutdown()


@pytest.fixture(autouse=True)
def _clean_safestream_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the developer's shell environment out of settings tests."""
    import os

    for name in list(os.environ):
        if name.startswith(
            (
                "KAFKA_",
                "TOPIC_",
                "OTEL_",
                "SERVICE_",
                "S3_",
                "QDRANT_",
                "REDIS_",
            )
        ) or name in {
            "LOG_LEVEL",
            "ENVIRONMENT",
        }:
            monkeypatch.delenv(name, raising=False)
