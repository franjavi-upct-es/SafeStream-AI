# shared/db/safestream_db/migrations/versions/0003_audit.py
"""Create content_events, api_clients and audit_reviews.

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-23
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
JSONB = postgresql.JSONB(astext_type=sa.Text())


def _created(name: str) -> sa.Column:  # type: ignore[type-arg]
    return sa.Column(
        name,
        sa.DateTime(timezone=True),
        server_default=sa.text("now()"),
        nullable=False,
    )


def upgrade() -> None:
    # op.f(): names are final (see 0001).
    op.create_table(
        "content_events",
        sa.Column("idempotency_key", sa.Text(), nullable=False),
        sa.Column("event_id", UUID, nullable=False),
        sa.Column("content_id", UUID, nullable=False),
        sa.Column("content_type", sa.String(length=16), nullable=False),
        sa.Column("source", sa.String(length=64), nullable=False),
        sa.Column("text", sa.Text(), nullable=True),
        sa.Column("media_ref", sa.Text(), nullable=True),
        sa.Column("metadata", JSONB, nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        _created("stored_at"),
        sa.PrimaryKeyConstraint(
            "idempotency_key", name=op.f("pk_content_events")
        ),
        sa.CheckConstraint(
            "content_type IN ('text', 'image')",
            name=op.f("ck_content_events_content_type"),
        ),
        sa.CheckConstraint(
            "(content_type = 'text' AND text IS NOT NULL AND media_ref IS NULL)"
            " OR (content_type = 'image' AND media_ref IS NOT NULL AND text IS NULL)",
            name=op.f("ck_content_events_payload_matches_type"),
        ),
    )
    op.create_index(
        op.f("ix_content_events_content_id"), "content_events", ["content_id"]
    )

    op.create_table(
        "api_clients",
        sa.Column("id", UUID, nullable=False),
        sa.Column("name", sa.String(length=64), nullable=False),
        sa.Column("key_sha256", sa.String(length=64), nullable=False),
        sa.Column("scopes", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column("role", sa.String(length=16), nullable=True),
        sa.Column("rate_limit_per_minute", sa.Integer(), nullable=False),
        _created("created_at"),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_api_clients")),
        sa.UniqueConstraint("name", name=op.f("uq_api_clients_name")),
        sa.UniqueConstraint(
            "key_sha256", name=op.f("uq_api_clients_key_sha256")
        ),
        sa.CheckConstraint(
            "key_sha256 ~ '^[0-9a-f]{64}$'",
            name=op.f("ck_api_clients_sha256_hex"),
        ),
        sa.CheckConstraint(
            "name ~ '^[a-z][a-z0-9_-]{0,63}$'",
            name=op.f("ck_api_clients_name_format"),
        ),
        sa.CheckConstraint(
            "cardinality(scopes) > 0 AND scopes <@ "
            "ARRAY['ingest', 'read', 'audit', 'admin']::text[]",
            name=op.f("ck_api_clients_scopes"),
        ),
        sa.CheckConstraint(
            "role IS NULL OR role IN ('viewer', 'auditor', 'supervisor', 'admin')",
            name=op.f("ck_api_clients_role"),
        ),
        sa.CheckConstraint(
            "NOT ('audit' = ANY(scopes))"
            " OR COALESCE(role IN ('auditor', 'supervisor', 'admin'), false)",
            name=op.f("ck_api_clients_audit_needs_reviewer_role"),
        ),
        sa.CheckConstraint(
            "rate_limit_per_minute BETWEEN 1 AND 100000",
            name=op.f("ck_api_clients_rate_limit"),
        ),
    )

    op.create_table(
        "audit_reviews",
        sa.Column("event_id", UUID, nullable=False),
        sa.Column("content_id", UUID, nullable=False),
        sa.Column("decision_event_id", UUID, nullable=False),
        sa.Column("previous_review_id", UUID, nullable=True),
        sa.Column("action", sa.String(length=16), nullable=False),
        sa.Column("final_decision", sa.String(length=32), nullable=True),
        sa.Column("reviewer_id", sa.String(length=128), nullable=False),
        sa.Column("reviewer_role", sa.String(length=16), nullable=False),
        sa.Column("note", sa.Text(), nullable=True),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("schema_version", sa.String(length=16), nullable=False),
        _created("created_at"),
        sa.PrimaryKeyConstraint("event_id", name=op.f("pk_audit_reviews")),
        sa.ForeignKeyConstraint(
            ["decision_event_id"],
            ["decisions.event_id"],
            name=op.f("fk_audit_reviews_decision_event_id_decisions"),
        ),
        sa.ForeignKeyConstraint(
            ["previous_review_id"],
            ["audit_reviews.event_id"],
            name=op.f("fk_audit_reviews_previous_review_id_audit_reviews"),
        ),
        sa.UniqueConstraint(
            "decision_event_id",
            "previous_review_id",
            name=op.f("uq_audit_reviews_follows"),
        ),
        sa.CheckConstraint(
            "action IN ('confirm', 'overturn', 'escalate')",
            name=op.f("ck_audit_reviews_action"),
        ),
        sa.CheckConstraint(
            "(action = 'overturn') = (final_decision IS NOT NULL)",
            name=op.f("ck_audit_reviews_overturn_has_final_decision"),
        ),
        sa.CheckConstraint(
            "final_decision IS NULL OR final_decision IN "
            "('allow', 'review_required', 'block')",
            name=op.f("ck_audit_reviews_final_decision"),
        ),
        sa.CheckConstraint(
            "reviewer_role IN ('viewer', 'auditor', 'supervisor', 'admin')",
            name=op.f("ck_audit_reviews_reviewer_role"),
        ),
    )
    # NULLs are distinct in a unique constraint, so the first review of a
    # decision needs its own partial unique index.
    op.create_index(
        op.f("ix_audit_reviews_first_review"),
        "audit_reviews",
        ["decision_event_id"],
        unique=True,
        postgresql_where=sa.text("previous_review_id IS NULL"),
    )
    op.create_index(
        op.f("ix_audit_reviews_decision_created"),
        "audit_reviews",
        ["decision_event_id", "created_at"],
    )


def downgrade() -> None:
    op.drop_index(
        op.f("ix_audit_reviews_decision_created"), table_name="audit_reviews"
    )
    op.drop_index(
        op.f("ix_audit_reviews_first_review"), table_name="audit_reviews"
    )
    op.drop_table("audit_reviews")
    op.drop_table("api_clients")
    op.drop_index(
        op.f("ix_content_events_content_id"), table_name="content_events"
    )
    op.drop_table("content_events")
