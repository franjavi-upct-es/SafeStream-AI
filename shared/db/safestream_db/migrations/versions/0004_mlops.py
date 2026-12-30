# shared/db/safestream_db/migrations/versions/0004_mlops.py
"""Create the MLOps and retention tables and `purge_expired()`.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

UUID = postgresql.UUID(as_uuid=True)
JSONB = postgresql.JSONB(astext_type=sa.Text())

# Runs with its owner's rights (SECURITY DEFINER), so mlops-worker can trigger
# retention without holding DELETE or UPDATE on anything. It takes no
# arguments: what expires is decided by `retention_policy` alone. The fixed
# search_path stops a caller from shadowing the tables it names.
PURGE = """
CREATE FUNCTION purge_expired()
RETURNS TABLE (content_deleted bigint, reviews_anonymised bigint)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE
    policy public.retention_policy%ROWTYPE;
    n_content bigint;
    n_reviews bigint;
BEGIN
    SELECT * INTO policy FROM public.retention_policy WHERE id = 1;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'no retention policy; run safestream-db migrate';
    END IF;

    DELETE FROM public.content_events
    WHERE stored_at < now() - make_interval(days => policy.content_days);
    GET DIAGNOSTICS n_content = ROW_COUNT;

    -- The outcome stays, because verdicts in force are derived from it. Who
    -- reviewed and what they wrote does not.
    UPDATE public.audit_reviews
    SET reviewer_id = 'anonymised', note = NULL
    WHERE created_at < now() - make_interval(days => policy.review_days)
      AND (reviewer_id <> 'anonymised' OR note IS NOT NULL);
    GET DIAGNOSTICS n_reviews = ROW_COUNT;

    INSERT INTO public.retention_runs
        (content_days, review_days, content_deleted, reviews_anonymised)
    VALUES (policy.content_days, policy.review_days, n_content, n_reviews);
    RETURN QUERY SELECT n_content, n_reviews;
END
$$
"""


def _now(name: str) -> sa.Column:  # type: ignore[type-arg]
    return sa.Column(
        name,
        sa.DateTime(timezone=True),
        server_default=sa.text("now()"),
        nullable=False,
    )


def _at(name: str) -> sa.Column:  # type: ignore[type-arg]
    return sa.Column(name, sa.DateTime(timezone=True), nullable=False)


def upgrade() -> None:
    # op.f(): names are final (see 0001).
    op.add_column(
        "content_events",
        sa.Column(
            "text_length",
            sa.Integer(),
            sa.Computed("char_length(text)", persisted=True),
            nullable=True,
        ),
    )
    op.create_index(
        op.f("ix_content_events_stored_at"), "content_events", ["stored_at"]
    )

    op.create_table(
        "model_versions",
        sa.Column("worker", sa.String(length=16), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("version", sa.String(length=64), nullable=False),
        sa.Column("uri", sa.Text(), nullable=False),
        sa.Column("revision", sa.Text(), nullable=True),
        sa.Column("task", sa.String(length=32), nullable=False),
        sa.Column("spec_sha256", sa.String(length=64), nullable=False),
        sa.Column("spec", JSONB, nullable=False),
        _now("first_served_at"),
        sa.CheckConstraint(
            "worker IN ('nlp', 'cv', 'embedding')",
            name=op.f("ck_model_versions_worker"),
        ),
        sa.CheckConstraint(
            "spec_sha256 ~ '^[0-9a-f]{64}$'",
            name=op.f("ck_model_versions_sha256_hex"),
        ),
        sa.PrimaryKeyConstraint(
            "worker", "name", "version", name=op.f("pk_model_versions")
        ),
    )

    op.create_table(
        "ground_truth",
        sa.Column("event_id", UUID, nullable=False),
        sa.Column("content_id", UUID, nullable=False),
        sa.Column("source", sa.String(length=64), nullable=False),
        sa.Column("taxonomy", sa.String(length=64), nullable=False),
        sa.Column("labels", JSONB, nullable=False),
        _at("occurred_at"),
        sa.Column("schema_version", sa.String(length=16), nullable=False),
        _now("stored_at"),
        sa.PrimaryKeyConstraint("event_id", name=op.f("pk_ground_truth")),
    )
    op.create_index(
        op.f("ix_ground_truth_content_id"),
        "ground_truth",
        ["content_id", "occurred_at"],
    )

    op.create_table(
        "drift_baselines",
        sa.Column("worker", sa.String(length=16), nullable=False),
        sa.Column("model_version", sa.Text(), nullable=False),
        sa.Column("feature", sa.String(length=96), nullable=False),
        sa.Column("samples", postgresql.ARRAY(sa.Float()), nullable=False),
        _at("window_start"),
        _at("window_end"),
        _now("created_at"),
        sa.CheckConstraint(
            "cardinality(samples) > 0",
            name=op.f("ck_drift_baselines_has_samples"),
        ),
        sa.PrimaryKeyConstraint(
            "worker",
            "model_version",
            "feature",
            name=op.f("pk_drift_baselines"),
        ),
    )

    op.create_table(
        "model_reports",
        sa.Column("id", UUID, nullable=False),
        sa.Column("worker", sa.String(length=16), nullable=False),
        sa.Column("model_name", sa.Text(), nullable=False),
        sa.Column("model_version", sa.Text(), nullable=False),
        _at("window_start"),
        _at("window_end"),
        sa.Column("recommendation", sa.String(length=16), nullable=False),
        sa.Column("reasons", JSONB, nullable=False),
        sa.Column("drift", JSONB, nullable=False),
        sa.Column("evaluation", JSONB, nullable=False),
        _now("created_at"),
        sa.CheckConstraint(
            "worker IN ('nlp', 'cv', 'pipeline')",
            name=op.f("ck_model_reports_worker"),
        ),
        sa.CheckConstraint(
            "recommendation IN ('none', 'investigate', 'retrain')",
            name=op.f("ck_model_reports_recommendation"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_model_reports")),
    )
    op.create_index(
        op.f("ix_model_reports_created_at"), "model_reports", ["created_at"]
    )

    op.create_table(
        "retention_policy",
        sa.Column("id", sa.Integer(), autoincrement=False, nullable=False),
        sa.Column("content_days", sa.Integer(), nullable=False),
        sa.Column("review_days", sa.Integer(), nullable=False),
        _now("updated_at"),
        sa.CheckConstraint(
            "id = 1", name=op.f("ck_retention_policy_single_row")
        ),
        sa.CheckConstraint(
            "content_days >= 1", name=op.f("ck_retention_policy_content_days")
        ),
        sa.CheckConstraint(
            "review_days >= 184", name=op.f("ck_retention_policy_review_days")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_retention_policy")),
    )
    op.create_table(
        "retention_runs",
        sa.Column(
            "id", sa.BigInteger(), sa.Identity(always=True), nullable=False
        ),
        _now("ran_at"),
        sa.Column("content_days", sa.Integer(), nullable=False),
        sa.Column("review_days", sa.Integer(), nullable=False),
        sa.Column("content_deleted", sa.BigInteger(), nullable=False),
        sa.Column("reviews_anonymised", sa.BigInteger(), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_retention_runs")),
    )
    op.execute(PURGE)
    # Functions are executable by everyone unless told otherwise.
    op.execute("REVOKE ALL ON FUNCTION purge_expired() FROM PUBLIC")


def downgrade() -> None:
    op.execute("DROP FUNCTION purge_expired()")
    for table in (
        "retention_runs",
        "retention_policy",
        "model_reports",
        "drift_baselines",
        "ground_truth",
        "model_versions",
    ):
        op.drop_table(table)
    op.drop_index(
        op.f("ix_content_events_stored_at"), table_name="content_events"
    )
    op.drop_column("content_events", "text_length")
