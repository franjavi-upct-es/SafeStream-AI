# shared/python/tests/test_schemas.py
"""Contract tests: JSON Schemas, fixtures and Pydantic models agree."""

import json
import shutil
from pathlib import Path

import pytest
from pydantic import ValidationError

from safestream_common import schemas
from safestream_common.schemas import (
    MODELS,
    ContentEvent,
    ContractViolation,
    check,
    parse,
    schema_errors,
    validate_document,
)

from .conftest import all_examples, load_example

EXAMPLES = all_examples()


def test_every_schema_has_valid_and_invalid_examples() -> None:
    seen = {(schema, kind) for schema, kind, _ in EXAMPLES}
    for name in MODELS:
        assert (name, "valid") in seen
        assert (name, "invalid") in seen


@pytest.mark.parametrize(
    ("schema", "kind", "path"),
    EXAMPLES,
    ids=[f"{s}/{k}/{p.stem}" for s, k, p in EXAMPLES],
)
def test_json_schema_and_model_agree_on_fixture(
    schema: str, kind: str, path: Path
) -> None:
    document = json.loads(path.read_text())
    expected_valid = kind == "valid"

    assert (schema_errors(schema, document) == []) is expected_valid

    model = MODELS[schema]
    if expected_valid:
        model.model_validate_json(path.read_text())
    else:
        with pytest.raises(ValidationError):
            model.model_validate_json(path.read_text())


@pytest.mark.parametrize(
    ("schema", "path"),
    [(s, p) for s, k, p in EXAMPLES if k == "valid"],
    ids=[f"{s}/{p.stem}" for s, k, p in EXAMPLES if k == "valid"],
)
def test_model_round_trip_is_schema_valid_and_lossless(
    schema: str, path: Path
) -> None:
    raw = path.read_text()
    model = MODELS[schema].model_validate_json(raw)
    out = model.to_document()
    assert schema_errors(schema, out) == []
    assert MODELS[schema].model_validate_json(json.dumps(out)) == model


def test_check_reports_no_problems() -> None:
    assert check() == []


def test_check_detects_a_fixture_in_the_wrong_folder(tmp_path: Path) -> None:
    examples = tmp_path / "examples"
    shutil.copytree(schemas.schemas_dir() / "examples", examples)
    bad = examples / "content_event" / "invalid" / "empty_text.json"
    shutil.move(bad, examples / "content_event" / "valid" / "empty_text.json")

    problems = check(examples)

    assert any(
        "valid/empty_text.json: JSON Schema disagrees" in p for p in problems
    )
    assert any(
        "valid/empty_text.json: Pydantic model disagrees" in p
        for p in problems
    )


def test_cli_check_exit_code() -> None:
    assert schemas._main(["check"]) == 0


def test_validate_document_reports_the_failing_path() -> None:
    doc = load_example("content_event", "valid", "text_jigsaw")
    doc["payload"]["text"] = ""

    with pytest.raises(ContractViolation) as info:
        validate_document("content_event", doc)

    assert info.value.schema_name == "content_event"
    assert any(err.startswith("payload/text:") for err in info.value.errors)


def test_parse_returns_model_for_valid_bytes() -> None:
    raw = json.dumps(
        load_example("content_event", "valid", "image_dataset")
    ).encode()
    event = parse(ContentEvent, raw)
    assert event.content_type == "image"
    assert event.payload.media_ref is not None


def test_parse_rejects_schema_violation_before_model() -> None:
    raw = json.dumps(
        load_example("content_event", "invalid", "wrong_schema_version")
    )
    with pytest.raises(ContractViolation):
        parse(ContentEvent, raw)


def test_unknown_schema_name_is_rejected() -> None:
    with pytest.raises(KeyError):
        schema_errors("not_a_schema", {})


def test_schemas_dir_honours_env_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "common.schema.json").write_text("{}")
    monkeypatch.setenv(schemas.SCHEMAS_DIR_ENV, str(tmp_path))
    assert schemas.schemas_dir() == tmp_path


def test_schemas_dir_falls_back_when_override_is_wrong(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(schemas.SCHEMAS_DIR_ENV, str(tmp_path / "missing"))
    assert (schemas.schemas_dir() / "content_event.schema.json").is_file()
