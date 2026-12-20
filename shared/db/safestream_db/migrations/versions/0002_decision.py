# shared/db/safestream_db/migrations/versions/0002_decisions.py
"""Create policy_versions, decisions and pending_decisions.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-20
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # op.f(): names are final (see 0001).
    op.create_table(
        "policy_versions",
        sa.Column("version", sa.String(length=64), nullable=False),
        sa.Column("content_sha256", sa.String(length=64), nullable=False),
        sa.Column(
            "policy", postgresql.JSONB(astext_type=sa.Text()), nullable=False
        ),
        sa.Column(
            "registered_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("version", name=op.f("pk_policy_versions")),
        sa.CheckConstraint(
            "content_sha256 ~ '^[0-9a-f]{64}$'",
            name=op.f("ck_policy_versions_sha256_hex"),
        ),
    )

    op.create_table(
        "decisions",
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("content_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.Text(), nullable=False),
        sa.Column("decision", sa.String(length=32), nullable=False),
        sa.Column("reason", sa.String(length=32), nullable=False),
        sa.Column("category", sa.String(length=64), nullable=True),
        sa.Column("score", sa.Float(), nullable=True),
        sa.Column(
            "scores", postgresql.JSONB(astext_type=sa.Text()), nullable=False
        ),
        sa.Column(
            "semantic_match",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
        ),
        sa.Column(
            "thresholds",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column("policy_version", sa.String(length=64), nullable=False),
        sa.Column(
            "model_versions",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column(
            "missing_workers",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("schema_version", sa.String(length=16), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("event_id", name=op.f("pk_decisions")),
        sa.UniqueConstraint(
            "idempotency_key", name=op.f("uq_decisions_idempotency_key")
        ),
        sa.ForeignKeyConstraint(
            ["policy_version"],
            ["policy_versions.version"],
            name=op.f("fk_decisions_policy_version_policy_versions"),
        ),
        sa.CheckConstraint(
            "decision IN ('allow', 'review_required', 'block')",
            name=op.f("ck_decisions_decision"),
        ),
        sa.CheckConstraint(
            (
                "reason IN ('threshold', 'semantic_override', "
                "'incomplete_results')"
            ),
            name=op.f("ck_decisions_reason"),
        ),
    )
    op.create_index(
        op.f("ix_decisions_content_id"), "decisions", ["content_id"]
    )
    op.create_index(
        op.f("ix_decisions_decided_at"), "decisions", ["decided_at"]
    )

    op.create_table(
        "pending_decisions",
        sa.Column("idempotency_key", sa.Text(), nullable=False),
        sa.Column("content_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("content_type", sa.String(length=16), nullable=False),
        sa.Column(
            "first_seen_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("deadline_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint(
            "idempotency_key", name=op.f("pk_pending_decisions")
        ),
        sa.CheckConstraint(
            "content_type IN ('text', 'image')",
            name=op.f("ck_pending_decisions_content_type"),
        ),
    )
    op.create_index(
        op.f("ix_pending_decisions_deadline_at"),
        "pending_decisions",
        ["deadline_at"],
    )


def downgrade() -> None:
    op.drop_index(
        op.f("ix_pending_decisions_deadline_at"),
        table_name="pending_decisions",
    )
    op.drop_table("pending_decisions")
    op.drop_index(op.f("ix_decisions_decided_at"), table_name="decisions")
    op.drop_index(op.f("ix_decisions_content_id"), table_name="decisions")
    op.drop_table("decisions")
    op.drop_table("policy_versions")
