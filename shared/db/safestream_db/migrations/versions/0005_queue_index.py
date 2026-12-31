# shared/db/safestream_db/migrations/versions/0005_queue_index.py
"""Index verdicts by value and time, for the queue and its counters.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-30
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        op.f("ix_decisions_decision_decided_at"),
        "decisions",
        ["decision", "decided_at"],
    )


def downgrade() -> None:
    op.drop_index(
        op.f("ix_decisions_decision_decided_at"), table_name="decisions"
    )
