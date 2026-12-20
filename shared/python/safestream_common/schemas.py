# shared/python/safestream_common/schemas.py
"""Event contracts: Pydantic mirrors of `shared/schemas/*.schema.json`.

The JSON Schemas are the source of truth (ADR-0011). The models here mirror
them for typed construction and parsing; `check()` (run in CI as
`python -m safestream_common.schemas check`) proves the two agree on every
example fixture.

Models are strict: parse Kafka payloads with `parse()` / `model_validate_json`
(JSON mode), and construct them in code with real `UUID` / `datetime` values.
"""

import argparse
import base64
import json
import os
import re
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from typing import Annotated, Any, ClassVar, Literal, Self
from uuid import UUID, uuid4

import referencing
import referencing.jsonschema
from jsonschema import Draft202012Validator
from pydantic import (
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    JsonValue,
    StringConstraints,
    ValidationError,
    model_validator,
)

SCHEMA_VERSION: Literal["1.0"] = "1.0"
SCHEMAS_DIR_ENV = "SAFESTREAM_SCHEMAS_DIR"

# --------------------------------------------------------------------------
# Shared field types (mirror common.schema.json $defs)
# --------------------------------------------------------------------------

_UUID_PATTERN = (
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-"
    r"[0-9a-f]{4}-[0-9a-f]{12}$"
)
_CATEGORY_PATTERN = r"^[a-z][a-z0-9_]{0,63}$"
_IDEMPOTENCY_PATTERN = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}:[0-9]{1,9}$"
_S3_URI_PATTERN = r"^s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/.+$"


def _canonical_uuid(value: Any) -> Any:
    # JSON Schema only accepts the lowercase hyphenated form; Pydantic's UUID
    # parser is more lenient (uppercase, braces, no hyphens). Align them.
    if isinstance(value, str) and not re.fullmatch(_UUID_PATTERN, value):
        raise ValueError("UUID must be lowercase and hyphenated")
    return value


Uuid = Annotated[UUID, BeforeValidator(_canonical_uuid)]
Category = Annotated[str, StringConstraints(pattern=_CATEGORY_PATTERN)]
Probability = Annotated[float, Field(ge=0.0, le=1.0)]
ScoreMap = dict[Category, Probability]
IdempotencyKey = Annotated[
    str, StringConstraints(pattern=_IDEMPOTENCY_PATTERN)
]
S3Uri = Annotated[
    str, StringConstraints(pattern=_S3_URI_PATTERN, max_length=1024)
]
ContentType = Literal["text", "image"]
Source = Literal["jigsaw", "image-dataset", "api"]
Worker = Literal["nlp", "cv", "embedding"]
DecisionValue = Literal["allow", "review_required", "block"]
Similarity = Annotated[float, Field(ge=-1.0, le=1.0)]


def make_idempotency_key(content_id: UUID, content_version: int = 1) -> str:
    """Build `<content_id>:<content_version>` (see common.schema.json)."""
    if not 0 <= content_version <= 999_999_999:
        raise ValueError("content_version must be between 0 and 999999999")
    return f"{content_id}:{content_version}"


def utcnow() -> datetime:
    return datetime.now(UTC)


class Contract(BaseModel):
    """Base for every event model."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    SCHEMA_NAME: ClassVar[str]
    # Narrowed to a Literal const by every concrete contract.
    schema_version: str

    def to_json_bytes(self) -> bytes:
        """Serialize for Kafka. Absent optional fields are omitted, not null."""
        return self.model_dump_json(exclude_none=True).encode("utf-8")

    def to_document(self) -> dict[str, Any]:
        """JSON-compatible dict, as it appears on the wire."""
        result: dict[str, Any] = json.loads(self.to_json_bytes())
        return result


class _Part(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


# --------------------------------------------------------------------------
# content_event  (topic: content.raw)
# --------------------------------------------------------------------------


class ContentPayload(_Part):
    text: Annotated[str, Field(min_length=1, max_length=20_000)] | None = None
    media_ref: S3Uri | None = None
    metadata: dict[str, JsonValue] | None = None


class ContentEvent(Contract):
    SCHEMA_NAME: ClassVar[str] = "content_event"

    event_id: Uuid
    content_id: Uuid
    content_type: ContentType
    source: Source
    occurred_at: AwareDatetime
    idempotency_key: IdempotencyKey
    payload: ContentPayload
    schema_version: Literal["1.0"] = SCHEMA_VERSION

    @model_validator(mode="after")
    def _payload_matches_type(self) -> Self:
        p = self.payload
        if self.content_type == "text" and (p.text is None or p.media_ref):
            raise ValueError("text events need payload.text and no media_ref")
        if self.content_type == "image" and (p.media_ref is None or p.text):
            raise ValueError("image events need payload.media_ref and no text")
        return self

    @classmethod
    def new_text(
        cls,
        text: str,
        *,
        source: Source,
        content_id: UUID | None = None,
        content_version: int = 1,
        metadata: dict[str, JsonValue] | None = None,
        occurred_at: datetime | None = None,
    ) -> "ContentEvent":
        cid = content_id or uuid4()
        return cls(
            event_id=uuid4(),
            content_id=cid,
            content_type="text",
            source=source,
            occurred_at=occurred_at or utcnow(),
            idempotency_key=make_idempotency_key(cid, content_version),
            payload=ContentPayload(text=text, metadata=metadata),
        )

    @classmethod
    def new_image(
        cls,
        media_ref: str,
        *,
        source: Source,
        content_id: UUID | None = None,
        content_version: int = 1,
        metadata: dict[str, JsonValue] | None = None,
        occurred_at: datetime | None = None,
    ) -> "ContentEvent":
        cid = content_id or uuid4()
        return cls(
            event_id=uuid4(),
            content_id=cid,
            content_type="image",
            source=source,
            occurred_at=occurred_at or utcnow(),
            idempotency_key=make_idempotency_key(cid, content_version),
            payload=ContentPayload(media_ref=media_ref, metadata=metadata),
        )


# --------------------------------------------------------------------------
# model_result  (topics: content.{nlp,cv,embedding}.results)
# --------------------------------------------------------------------------


class ModelRef(_Part):
    name: Annotated[str, Field(min_length=1, max_length=256)]
    version: Annotated[str, Field(min_length=1, max_length=64)]


class Neighbour(_Part):
    content_id: Uuid
    similarity: Similarity
    category: Category
    decision: DecisionValue


class ModelResult(Contract):
    SCHEMA_NAME: ClassVar[str] = "model_result"

    event_id: Uuid
    content_id: Uuid
    source_event_id: Uuid
    idempotency_key: IdempotencyKey
    worker: Worker
    model: ModelRef
    produced_at: AwareDatetime
    latency_ms: Annotated[float, Field(ge=0)]
    scores: Annotated[ScoreMap, Field(min_length=1)] | None = None
    neighbours: Annotated[list[Neighbour], Field(max_length=10)] | None = None
    schema_version: Literal["1.0"] = SCHEMA_VERSION

    @model_validator(mode="after")
    def _output_matches_worker(self) -> Self:
        if self.worker in ("nlp", "cv"):
            if self.scores is None or self.neighbours is not None:
                raise ValueError(f"{self.worker} results need scores only")
        elif self.neighbours is None or self.scores is not None:
            raise ValueError("embedding results need neighbours only")
        return self


# --------------------------------------------------------------------------
# decision  (topic: content.decisions)
# --------------------------------------------------------------------------


class SemanticMatch(_Part):
    content_id: Uuid
    similarity: Similarity
    category: Category


class Thresholds(_Part):
    review: Probability
    block: Probability


class ModelVersion(_Part):
    worker: Worker
    name: Annotated[str, Field(min_length=1, max_length=256)]
    version: Annotated[str, Field(min_length=1, max_length=64)]


class Decision(Contract):
    SCHEMA_NAME: ClassVar[str] = "decision"

    event_id: Uuid
    content_id: Uuid
    idempotency_key: IdempotencyKey
    decision: DecisionValue
    reason: Literal["threshold", "semantic_override", "incomplete_results"]
    category: Category | None = None
    score: Probability | None = None
    scores: ScoreMap
    semantic_match: SemanticMatch | None = None
    thresholds: Thresholds
    policy_version: Annotated[str, Field(min_length=1, max_length=64)]
    model_versions: list[ModelVersion]
    missing_workers: list[Worker]
    decided_at: AwareDatetime
    schema_version: Literal["1.0"] = SCHEMA_VERSION

    @model_validator(mode="after")
    def _reason_is_consistent(self) -> Self:
        if len(set(self.missing_workers)) != len(self.missing_workers):
            raise ValueError("missing_workers must be unique")
        if (self.reason == "semantic_override") != (
            self.semantic_match is not None
        ):
            raise ValueError(
                "semantic_match is present iff reason is semantic_override"
            )
        if self.reason == "incomplete_results" and (
            self.decision != "review_required" or not self.missing_workers
        ):
            raise ValueError(
                "incomplete_results requires review_required and missing_workers"
            )
        return self


# --------------------------------------------------------------------------
# audit_event  (topic: content.audit)
# --------------------------------------------------------------------------


class Reviewer(_Part):
    id: Annotated[str, Field(min_length=1, max_length=128)]
    role: Literal["viewer", "auditor", "supervisor", "admin"]


class AuditEvent(Contract):
    SCHEMA_NAME: ClassVar[str] = "audit_event"

    event_id: Uuid
    content_id: Uuid
    decision_event_id: Uuid
    action: Literal["confirm", "overturn", "escalate"]
    final_decision: DecisionValue | None = None
    reviewer: Reviewer
    note: Annotated[str, Field(max_length=2000)] | None = None
    occurred_at: AwareDatetime
    schema_version: Literal["1.0"] = SCHEMA_VERSION

    @model_validator(mode="after")
    def _final_decision_iff_overturn(self) -> Self:
        if (self.action == "overturn") != (self.final_decision is not None):
            raise ValueError(
                "final_decision is present iff action is overturn"
            )
        return self


# --------------------------------------------------------------------------
# dlq_envelope  (topic: content.dlq)
# --------------------------------------------------------------------------


class DlqSource(_Part):
    topic: Annotated[str, Field(min_length=1, max_length=249)]
    partition: Annotated[int, Field(ge=0)]
    offset: Annotated[int, Field(ge=0)]


class DlqError(_Part):
    type: Annotated[str, StringConstraints(pattern=_CATEGORY_PATTERN)]
    message: Annotated[str, Field(max_length=4000)]


class DlqOriginal(_Part):
    key_b64: str | None = None
    value_b64: str
    headers: dict[str, str]


class DlqEnvelope(Contract):
    SCHEMA_NAME: ClassVar[str] = "dlq_envelope"

    event_id: Uuid
    content_id: Uuid | None = None
    service: Annotated[str, Field(min_length=1, max_length=64)]
    consumer_group: Annotated[str, Field(min_length=1, max_length=128)]
    source: DlqSource
    error: DlqError
    attempts: Annotated[int, Field(ge=1)]
    original: DlqOriginal
    failed_at: AwareDatetime
    schema_version: Literal["1.0"] = SCHEMA_VERSION

    @classmethod
    def from_failed_record(
        cls,
        *,
        service: str,
        consumer_group: str,
        topic: str,
        partition: int,
        offset: int,
        key: bytes | None,
        value: bytes,
        headers: Sequence[tuple[str, bytes | None]],
        error_type: str,
        error_message: str,
        attempts: int,
        content_id: UUID | None = None,
    ) -> "DlqEnvelope":
        """Wrap a Kafka record that could not be processed.

        Header values that are not valid UTF-8 are kept base64-encoded under
        a `<name>.b64` key so nothing is lost.
        """
        decoded: dict[str, str] = {}
        for name, raw in headers:
            if raw is None:
                continue
            try:
                decoded[name] = raw.decode("utf-8")
            except UnicodeDecodeError:
                decoded[f"{name}.b64"] = base64.b64encode(raw).decode("ascii")
        return cls(
            event_id=uuid4(),
            content_id=content_id,
            service=service,
            consumer_group=consumer_group,
            source=DlqSource(topic=topic, partition=partition, offset=offset),
            error=DlqError(type=error_type, message=error_message[:4000]),
            attempts=attempts,
            original=DlqOriginal(
                key_b64=base64.b64encode(key).decode("ascii") if key else None,
                value_b64=base64.b64encode(value).decode("ascii"),
                headers=decoded,
            ),
            failed_at=utcnow(),
        )


# --------------------------------------------------------------------------
# ground_truth  (topic: content.ground_truth)
# --------------------------------------------------------------------------


class GroundTruth(Contract):
    SCHEMA_NAME: ClassVar[str] = "ground_truth"

    event_id: Uuid
    content_id: Uuid
    source: Source
    taxonomy: Category
    labels: Annotated[dict[Category, Literal[0, 1]], Field(min_length=1)]
    occurred_at: AwareDatetime
    schema_version: Literal["1.0"] = SCHEMA_VERSION


# --------------------------------------------------------------------------
# JSON Schema registry and validation
# --------------------------------------------------------------------------

MODELS: dict[str, type[Contract]] = {
    m.SCHEMA_NAME: m
    for m in (
        ContentEvent,
        ModelResult,
        Decision,
        AuditEvent,
        DlqEnvelope,
        GroundTruth,
    )
}
SCHEMA_NAMES: tuple[str, ...] = tuple(MODELS)
_ID_PREFIX = "urn:safestream:schemas:"


class ContractViolation(ValueError):
    """A document does not satisfy its JSON Schema."""

    def __init__(self, schema_name: str, errors: Sequence[str]) -> None:
        self.schema_name = schema_name
        self.errors = list(errors)
        super().__init__(f"{schema_name}: " + "; ".join(self.errors))


def schemas_dir() -> Path:
    """Locate the schema files.

    Order: $SAFESTREAM_SCHEMAS_DIR, the copy packaged in the wheel, then the
    repository checkout (editable installs).
    """
    override = os.environ.get(SCHEMAS_DIR_ENV)
    candidates = [Path(override)] if override else []
    here = Path(__file__).resolve().parent
    candidates += [here / "_schemas", here.parents[1] / "schemas"]
    for candidate in candidates:
        if (candidate / "common.schema.json").is_file():
            return candidate
    raise FileNotFoundError(
        f"JSON Schemas not found; set {SCHEMAS_DIR_ENV}. Tried: "
        + ", ".join(str(c) for c in candidates)
    )


def _load_json(path: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return data


@cache
def _registry() -> referencing.Registry[Any]:
    resources = []
    for path in sorted(schemas_dir().glob("*.schema.json")):
        doc = _load_json(path)
        resources.append(
            (
                doc["$id"],
                referencing.jsonschema.DRAFT202012.create_resource(doc),
            )
        )
    registry: referencing.Registry[Any] = (
        referencing.Registry().with_resources(resources)
    )
    return registry


@cache
def validator_for(schema_name: str) -> Draft202012Validator:
    if schema_name not in MODELS:
        raise KeyError(f"unknown schema: {schema_name}")
    schema = _load_json(schemas_dir() / f"{schema_name}.schema.json")
    return Draft202012Validator(
        schema,
        registry=_registry(),
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    )


def schema_errors(schema_name: str, document: Any) -> list[str]:
    """Human-readable JSON Schema violations, empty when valid."""
    validator = validator_for(schema_name)
    return sorted(
        f"{'/'.join(str(p) for p in err.absolute_path) or '<root>'}: {err.message}"
        for err in validator.iter_errors(document)
    )


def validate_document(schema_name: str, document: Any) -> None:
    errors = schema_errors(schema_name, document)
    if errors:
        raise ContractViolation(schema_name, errors)


def parse[C: Contract](model: type[C], raw: bytes | str) -> C:
    """Validate `raw` against the JSON Schema, then build the model.

    Raises ContractViolation (schema) or pydantic.ValidationError (model).
    """
    document = json.loads(raw)
    validate_document(model.SCHEMA_NAME, document)
    return model.model_validate_json(raw)


# --------------------------------------------------------------------------
# Consistency check (CI: `python -m safestream_common.schemas check`)
# --------------------------------------------------------------------------


def _model_accepts(model: type[Contract], document: Mapping[str, Any]) -> bool:
    try:
        model.model_validate_json(json.dumps(document))
    except ValidationError:
        return False
    return True


def check(examples_dir: Path | None = None) -> list[str]:
    """Verify schemas, fixtures and models agree. Returns a list of problems."""
    base = schemas_dir()
    examples = examples_dir or base / "examples"
    problems: list[str] = []

    for path in sorted(base.glob("*.schema.json")):
        doc = _load_json(path)
        stem = path.name.removesuffix(".schema.json")
        try:
            Draft202012Validator.check_schema(doc)
        except Exception as exc:  # jsonschema.SchemaError
            problems.append(
                f"{path.name}: not a valid draft 2020-12 schema: {exc}"
            )
        if doc.get("$id") != _ID_PREFIX + stem:
            problems.append(f"{path.name}: $id must be {_ID_PREFIX}{stem}")
        if stem != "common":
            if stem not in MODELS:
                problems.append(f"{path.name}: no Pydantic model mirrors it")
            version = doc.get("properties", {}).get("schema_version", {})
            if "const" not in version:
                problems.append(f"{path.name}: schema_version must be a const")

    for name, model in MODELS.items():
        if not (base / f"{name}.schema.json").is_file():
            problems.append(f"{name}: model has no schema file")
            continue
        for kind, expected in (("valid", True), ("invalid", False)):
            fixtures = sorted((examples / name / kind).glob("*.json"))
            if not fixtures:
                problems.append(f"{name}: no {kind} examples")
            for fixture in fixtures:
                doc = _load_json(fixture)
                label = f"{name}/{kind}/{fixture.name}"
                errors = schema_errors(name, doc)
                if (not errors) != expected:
                    detail = "; ".join(errors) if errors else "accepted"
                    problems.append(
                        f"{label}: JSON Schema disagrees ({detail})"
                    )
                if _model_accepts(model, doc) != expected:
                    problems.append(f"{label}: Pydantic model disagrees")
                if expected and not errors:
                    roundtrip = model.model_validate_json(json.dumps(doc))
                    rt_errors = schema_errors(name, roundtrip.to_document())
                    if rt_errors:
                        problems.append(
                            f"{label}: model output invalid: {rt_errors}"
                        )
    return problems


def _main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m safestream_common.schemas"
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("check", help="validate schemas, examples and model parity")
    args = parser.parse_args(argv)

    if args.command == "check":
        problems = check()
        for problem in problems:
            print(f"FAIL {problem}", file=sys.stderr)
        print(
            f"{len(SCHEMA_NAMES)} schemas checked, {len(problems)} problem(s)",
            file=sys.stderr,
        )
        return 1 if problems else 0
    return 2  # pragma: no cover - argparse enforces the choices


if __name__ == "__main__":
    sys.exit(_main())
