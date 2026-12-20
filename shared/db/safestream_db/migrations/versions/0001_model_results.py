# shared/db/safestream_db/migrations/versions/0001_model_results.py
"""Create model_results-table.

Revision ID: 0001
Revises: Francisco Javier Mercader Martínez
Create Date: 2026-11-11
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # op.f() marks names as final; without it Alembic applies the metadata
    # naming convention a second time (ck_model_results_ck_model_results_...).
    op.create_table(
        "model_results",
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("content_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "source_event_id", postgresql.UUID(as_uuid=True), nullable=False
        ),
        sa.Column("idempotency_key", sa.Text(), nullable=False),
        sa.Column("worker", sa.String(length=16), nullable=False),
        sa.Column("model_name", sa.Text(), nullable=False),
        sa.Column("model_version", sa.Text(), nullable=False),
        sa.Column(
            "scores", postgresql.JSONB(astext_type=sa.Text()), nullable=True
        ),
        sa.Column(
            "neighbours",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
        ),
        sa.Column("latency_ms", sa.Float(), nullable=False),
        sa.Column(
            "source_occurred_at", sa.DateTime(timezone=True), nullable=False
        ),
        sa.Column("produced_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("schema_version", sa.String(length=16), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("event_id", name=op.f("pk_model_results")),
        sa.UniqueConstraint(
            "idempotency_key",
            "worker",
            name=op.f("uq_model_results_idempotency_worker"),
        ),
        sa.CheckConstraint(
            "worker IN ('nlp', 'cv', 'embedding')",
            name=op.f("ck_model_results_worker"),
        ),
        sa.CheckConstraint(
            "(worker = 'embedding' AND neighbours IS NOT NULL AND scores IS NULL)"
            " OR (worker <> 'embedding' AND scores IS NOT NULL AND neighbours IS NULL)",
            name=op.f("ck_model_results_output_matches_worker"),
        ),
        sa.CheckConstraint(
            "latency_ms >= 0",
            name=op.f("ck_model_results_latency_non_negative"),
        ),
    )
    op.create_index(
        op.f("ix_model_results_content_id"), "model_results", ["content_id"]
    )
    op.create_index(
        op.f("ix_model_results_produced_at"), "model_results", ["produced_at"]
    )


def downgrade() -> None:
    op.drop_index(
        op.f("ix_model_results_produced_at"), table_name="model_results"
    )
    op.drop_index(
        op.f("ix_model_results_content_id"), table_name="model_results"
    )
    op.drop_table("model_results")
