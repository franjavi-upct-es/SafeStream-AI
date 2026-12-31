# shared/db/safestream_db/tables.py
"""Table definitions. Alembic revisions must keep the database equal to this
metadata; `safestream-db check` fails when they drift."""

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    Computed,
    DateTime,
    Float,
    ForeignKey,
    Identity,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID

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
    # The review queue and its counters look for one verdict in a time range.
    Index("ix_decisions_decision_decided_at", "decision", "decided_at"),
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


# The content itself, as received on content.raw, so auditors can read what
# they judge (ADR-0018). Written by decision-engine, which already consumes
# content.raw. Insert-only for the services; `purge_expired()` deletes rows
# older than the retention period (ADR-0022).
content_events = Table(
    "content_events",
    metadata,
    Column("idempotency_key", Text, primary_key=True),
    Column("event_id", UUID(as_uuid=True), nullable=False),
    Column("content_id", UUID(as_uuid=True), nullable=False),
    Column("content_type", String(16), nullable=False),
    Column("source", String(64), nullable=False),
    Column("text", Text, nullable=True),
    Column("media_ref", Text, nullable=True),
    Column("metadata", JSONB, nullable=False),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column(
        "stored_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    # Lets mlops-worker watch input drift without being allowed to read text.
    Column(
        "text_length",
        Integer,
        Computed("char_length(text)", persisted=True),
        nullable=True,
    ),
    CheckConstraint("content_type IN ('text', 'image')", name="content_type"),
    CheckConstraint(
        "(content_type = 'text' AND text IS NOT NULL AND media_ref IS NULL)"
        " OR (content_type = 'image' AND media_ref IS NOT NULL AND text IS NULL)",
        name="payload_matches_type",
    ),
    Index("ix_content_events_content_id", "content_id"),
    Index("ix_content_events_stored_at", "stored_at"),
)

# API clients of the gateway (ADR-0017). Keys are stored as SHA-256 only.
# A client with a `role` is a person (an auditor using the UI); one without is
# a service. Revocation is the only change allowed after creation: the
# application role may UPDATE `revoked_at` and nothing else.
api_clients = Table(
    "api_clients",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True),
    Column("name", String(64), nullable=False),
    Column("key_sha256", String(64), nullable=False),
    Column("scopes", ARRAY(Text), nullable=False),
    Column("role", String(16), nullable=True),
    Column("rate_limit_per_minute", Integer, nullable=False),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column("expires_at", DateTime(timezone=True), nullable=True),
    Column("revoked_at", DateTime(timezone=True), nullable=True),
    UniqueConstraint("name", name="uq_api_clients_name"),
    UniqueConstraint("key_sha256", name="uq_api_clients_key_sha256"),
    CheckConstraint("key_sha256 ~ '^[0-9a-f]{64}$'", name="sha256_hex"),
    CheckConstraint("name ~ '^[a-z][a-z0-9_-]{0,63}$'", name="name_format"),
    CheckConstraint(
        "cardinality(scopes) > 0 AND scopes <@ "
        "ARRAY['ingest', 'read', 'audit', 'admin']::text[]",
        name="scopes",
    ),
    CheckConstraint(
        "role IS NULL OR role IN ('viewer', 'auditor', 'supervisor', 'admin')",
        name="role",
    ),
    # Reviews carry a person's role; services never review.
    CheckConstraint(
        "NOT ('audit' = ANY(scopes))"
        " OR COALESCE(role IN ('auditor', 'supervisor', 'admin'), false)",
        name="audit_needs_reviewer_role",
    ),
    CheckConstraint(
        "rate_limit_per_minute BETWEEN 1 AND 100000", name="rate_limit"
    ),
)

# Human reviews of decisions (the `audit_event` contract, plus the review it
# follows). Append-only: a correction is a new review. History per decision
# is linear: each review names the one it follows (`previous_review_id`),
# and the unique constraints let only one review follow any given state, so
# two auditors acting on the same item cannot both win (ADR-0018).
audit_reviews = Table(
    "audit_reviews",
    metadata,
    Column("event_id", UUID(as_uuid=True), primary_key=True),
    Column("content_id", UUID(as_uuid=True), nullable=False),
    Column(
        "decision_event_id",
        UUID(as_uuid=True),
        ForeignKey("decisions.event_id"),
        nullable=False,
    ),
    Column(
        "previous_review_id",
        UUID(as_uuid=True),
        ForeignKey("audit_reviews.event_id"),
        nullable=True,
    ),
    Column("action", String(16), nullable=False),
    Column("final_decision", String(32), nullable=True),
    Column("reviewer_id", String(128), nullable=False),
    Column("reviewer_role", String(16), nullable=False),
    Column("note", Text, nullable=True),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("schema_version", String(16), nullable=False),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    UniqueConstraint(
        "decision_event_id",
        "previous_review_id",
        name="uq_audit_reviews_follows",
    ),
    CheckConstraint(
        "action IN ('confirm', 'overturn', 'escalate')", name="action"
    ),
    CheckConstraint(
        "(action = 'overturn') = (final_decision IS NOT NULL)",
        name="overturn_has_final_decision",
    ),
    CheckConstraint(
        "final_decision IS NULL OR final_decision IN "
        "('allow', 'review_required', 'block')",
        name="final_decision",
    ),
    CheckConstraint(
        "reviewer_role IN ('viewer', 'auditor', 'supervisor', 'admin')",
        name="reviewer_role",
    ),
    Index(
        "ix_audit_reviews_first_review",
        "decision_event_id",
        unique=True,
        postgresql_where=text("previous_review_id IS NULL"),
    ),
    Index(
        "ix_audit_reviews_decision_created", "decision_event_id", "created_at"
    ),
)


# -- MLOps (Phase 5, ADR-0021) --------------------------------------------------

# Every model a worker has served, recorded by the worker before it consumes
# anything. `model_version` in results and decisions points here, and from
# here to the exact weights: a pinned Hub commit or an MLflow version.
model_versions = Table(
    "model_versions",
    metadata,
    Column("worker", String(16), primary_key=True),
    Column("name", Text, primary_key=True),
    Column("version", String(64), primary_key=True),
    Column("uri", Text, nullable=False),
    Column("revision", Text, nullable=True),
    Column("task", String(32), nullable=False),
    Column("spec_sha256", String(64), nullable=False),
    Column("spec", JSONB, nullable=False),
    Column(
        "first_served_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    CheckConstraint("worker IN ('nlp', 'cv', 'embedding')", name="worker"),
    CheckConstraint("spec_sha256 ~ '^[0-9a-f]{64}$'", name="sha256_hex"),
)

# Reference labels from content.ground_truth (ADR-0009). Insert-only, and
# readable by mlops-worker alone: nothing that decides may see them.
ground_truth = Table(
    "ground_truth",
    metadata,
    Column("event_id", UUID(as_uuid=True), primary_key=True),
    Column("content_id", UUID(as_uuid=True), nullable=False),
    Column("source", String(64), nullable=False),
    Column("taxonomy", String(64), nullable=False),
    Column("labels", JSONB, nullable=False),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("schema_version", String(16), nullable=False),
    Column(
        "stored_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Index("ix_ground_truth_content_id", "content_id", "occurred_at"),
)

# What "normal" looks like for one model version and feature: the first values
# it produced, frozen. Drift is always measured against this sample.
drift_baselines = Table(
    "drift_baselines",
    metadata,
    Column("worker", String(16), primary_key=True),
    Column("model_version", Text, primary_key=True),
    Column("feature", String(96), primary_key=True),
    Column("samples", ARRAY(Float), nullable=False),
    Column("window_start", DateTime(timezone=True), nullable=False),
    Column("window_end", DateTime(timezone=True), nullable=False),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    CheckConstraint("cardinality(samples) > 0", name="has_samples"),
)

# One row per model version (or, for `pipeline`, per policy version) and run
# of the monitor: drift, quality against ground truth, and what to do.
model_reports = Table(
    "model_reports",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True),
    Column("worker", String(16), nullable=False),
    Column("model_name", Text, nullable=False),
    Column("model_version", Text, nullable=False),
    Column("window_start", DateTime(timezone=True), nullable=False),
    Column("window_end", DateTime(timezone=True), nullable=False),
    Column("recommendation", String(16), nullable=False),
    Column("reasons", JSONB, nullable=False),
    Column("drift", JSONB, nullable=False),
    Column("evaluation", JSONB, nullable=False),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    CheckConstraint("worker IN ('nlp', 'cv', 'pipeline')", name="worker"),
    CheckConstraint(
        "recommendation IN ('none', 'investigate', 'retrain')",
        name="recommendation",
    ),
    Index("ix_model_reports_created_at", "created_at"),
)

# -- retention (Phase 5, ADR-0022) ----------------------------------------------

# The one row `purge_expired()` obeys. Written by `safestream-db migrate` from
# the environment; no service role can change it.
retention_policy = Table(
    "retention_policy",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=False),
    Column("content_days", Integer, nullable=False),
    Column("review_days", Integer, nullable=False),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    CheckConstraint("id = 1", name="single_row"),
    CheckConstraint("content_days >= 1", name="content_days"),
    # Six calendar months are at most 184 days: the period in which a
    # moderation decision can be appealed under the DSA (Art. 20).
    CheckConstraint("review_days >= 184", name="review_days"),
)

# Proof that retention runs, and what each run removed.
retention_runs = Table(
    "retention_runs",
    metadata,
    Column("id", BigInteger, Identity(always=True), primary_key=True),
    Column(
        "ran_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    ),
    Column("content_days", Integer, nullable=False),
    Column("review_days", Integer, nullable=False),
    Column("content_deleted", BigInteger, nullable=False),
    Column("reviews_anonymised", BigInteger, nullable=False),
)
