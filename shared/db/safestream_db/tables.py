# shared/db/safestream_db/tables.py
"""Table definitions. Alembic revisions must keep the database equal to this
metadata; `safestream-db check` fails when they drift."""

from sqlalchemy import (
    CheckConstraint,
    Column,
    DateTime,
    Float,
    Index,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID

# Deterministic constraint names, so migrations can reference them
metadata = MetaData(
    naming_convention={
        "ix": "ix_%(table_name)s_%(column_0_name)s",
        "uq": "uq_%(table_name)s_%(column_0_name)s",
        "ck": "ck_%(table_name)s_%(constraint_name)s",
        "pk": "pk_%(table_name)s",
    }
)


# One row per (content revision, worker). Rows are immutable: the application
# role may INSERT and SELECT only, which keeps results auditable.
model_results = Table(
    "model_results",
    metadata,
    Column("event_id", UUID(as_uuid=True), primary_key=True),
    Column("content_id", UUID(as_uuid=True), nullable=False),
    Column("source_event_id", UUID(as_uuid=True), nullable=False),
    Column("idempotency_key", Text, nullable=False),
    Column("worker", String(16), nullable=False),
    Column("model_name", Text, nullable=False),
    Column("model_version", Text, nullable=False),
    # none_as_null: Python None must become SQL NULL, not JSON `null`, or
    # the output_matches_worker check rejects valid rows.
    Column("scores", JSONB(none_as_null=True), nullable=True),
    Column("neighbours", JSONB(none_as_null=True), nullable=True),
    Column("latency_ms", Float, nullable=False),
    Column("source_occured_at", DateTime(timezone=True), nullable=False),
    Column("produced_at", DateTime(timezone=True), nullable=False),
    Column("schema_version", String(16), nullable=False),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    UniqueConstraint(
        "idempotency_key",
        "worker",
        name="uq_model_results_idempotency_key_worker",
    ),
    CheckConstraint("worker IN ('nlp', 'cv', 'embedding')", name="worker"),
    CheckConstraint(
        "(worker = 'embedding' AND neighbours IS NOT NULL AND scores IS NULL)"
        " OR (worker <> 'embedding' AND scores IS NOT NULL AND neighbours IS NULL)",
        name="output_matches_worker",
    ),
    CheckConstraint("latency_ms >= 0", name="latency_non_negative"),
    Index("ix_model_results_content_id", "content_id"),
    Index("ix_model_results_produced_at", "produced_at"),
)
