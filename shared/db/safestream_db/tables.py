# shared/db/safestream_db/tables.py
"""Table definitions. Alembic revisions must keep the database equal to this
metadata; `safestream-db check` fails when they drift."""

from sqlalchemy import (
    CheckConstraint,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Index,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID

# Deterministic constraint names, so migrations can reference them.
metadata = MetaData(
    naming_convention={
        "ix": "ix_%(table_name)s_%(column_0_name)s",
        "uq": "uq_%(table_name)s_%(column_0_name)s",
        "ck": "ck_%(table_name)s_%(constraint_name)s",
        "pk": "pk_%(table_name)s",
        "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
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
    Column("source_occurred_at", DateTime(timezone=True), nullable=False),
    Column("produced_at", DateTime(timezone=True), nullable=False),
    Column("schema_version", String(16), nullable=False),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    UniqueConstraint(
        "idempotency_key", "worker", name="uq_model_results_idempotency_worker"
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


# Every policy the decision engine ever applied, keyed by its version. The
# content hash makes a silently edited policy that kept its version number
# detectable (the engine refuses to start). Insert-only.
policy_versions = Table(
    "policy_versions",
    metadata,
    Column("version", String(64), primary_key=True),
    Column("content_sha256", String(64), nullable=False),
    Column("policy", JSONB, nullable=False),
    Column(
        "registered_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    CheckConstraint("content_sha256 ~ '^[0-9a-f]{64}$'", name="sha256_hex"),
)

# Final verdicts, one per content revision (rule 4: written only by
# decision-engine). Everything needed to reproduce the verdict is stored.
# Insert-only.
decisions = Table(
    "decisions",
    metadata,
    Column("event_id", UUID(as_uuid=True), primary_key=True),
    Column("content_id", UUID(as_uuid=True), nullable=False),
    Column("idempotency_key", Text, nullable=False),
    Column("decision", String(32), nullable=False),
    Column("reason", String(32), nullable=False),
    Column("category", String(64), nullable=True),
    Column("score", Float, nullable=True),
    Column("scores", JSONB, nullable=False),
    Column("semantic_match", JSONB(none_as_null=True), nullable=True),
    Column("thresholds", JSONB, nullable=False),
    Column(
        "policy_version",
        String(64),
        ForeignKey("policy_versions.version"),
        nullable=False,
    ),
    Column("model_versions", JSONB, nullable=False),
    Column("missing_workers", JSONB, nullable=False),
    Column("decided_at", DateTime(timezone=True), nullable=False),
    Column("schema_version", String(16), nullable=False),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    UniqueConstraint("idempotency_key", name="uq_decisions_idempotency_key"),
    CheckConstraint(
        "decision IN ('allow', 'review_required', 'block')", name="decision"
    ),
    CheckConstraint(
        "reason IN ('threshold', 'semantic_override', 'incomplete_results')",
        name="reason",
    ),
    Index("ix_decisions_content_id", "content_id"),
    Index("ix_decisions_decided_at", "decided_at"),
)

# Working state of the join: content revisions still waiting for required
# results. Rows are deleted once decided; `deadline_at` drives the timeout
# sweeper (claimed with a lease, so replicas never decide the same row twice
# at the same moment). The only mutable table.
pending_decisions = Table(
    "pending_decisions",
    metadata,
    Column("idempotency_key", Text, primary_key=True),
    Column("content_id", UUID(as_uuid=True), nullable=False),
    Column("content_type", String(16), nullable=False),
    Column(
        "first_seen_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column("deadline_at", DateTime(timezone=True), nullable=False),
    CheckConstraint("content_type IN ('text', 'image')", name="content_type"),
    Index("ix_pending_decisions_deadline_at", "deadline_at"),
)
