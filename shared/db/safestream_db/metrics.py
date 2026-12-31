# shared/db/safestream_db/metrics.py
"""MLOps summary over a recent window (`GET /v1/metrics/summary`).

Everything is computed from the system of record (decisions, reviews,
results, content), so the numbers match what an audit would find. The
overturn rate is the share of reviewed blocks and allows that a person
reversed: a second opinion next to the ground-truth evaluation in
`model_reports`.
"""

from collections import Counter
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from safestream_db.audit import OLDEST_JUDGEABLE

_DECISIONS = text(
    """
    SELECT decision, reason, count(*) AS n FROM decisions
    WHERE decided_at >= now() - make_interval(mins => :minutes)
    GROUP BY decision, reason
    """
)
_REVIEWS = text(
    """
    SELECT a.action, d.decision = 'review_required' AS undecided,
           count(*) AS n
    FROM audit_reviews a JOIN decisions d ON d.event_id = a.decision_event_id
    WHERE a.created_at >= now() - make_interval(mins => :minutes)
    GROUP BY 1, 2
    """
)
_QUEUE = text(
    f"""
    SELECT count(*) FILTER (WHERE r.action IS NULL) AS unreviewed,
           count(*) FILTER (WHERE r.action = 'escalate') AS escalated
    FROM decisions d
    LEFT JOIN LATERAL (
        SELECT a.action FROM audit_reviews a
        WHERE a.decision_event_id = d.event_id
        ORDER BY a.created_at DESC, a.event_id DESC LIMIT 1
    ) r ON true
    WHERE d.decision = 'review_required'
      AND d.decided_at >= {OLDEST_JUDGEABLE}
      AND (d.created_at > now() - interval '1 day' OR EXISTS (
          SELECT 1 FROM content_events c
          WHERE c.idempotency_key = d.idempotency_key))
    """
)
_LATENCY = text(
    """
    SELECT c.content_type,
           count(*) AS n,
           percentile_cont(0.50) WITHIN GROUP (ORDER BY t.ms) AS p50,
           percentile_cont(0.95) WITHIN GROUP (ORDER BY t.ms) AS p95
    FROM decisions d
    JOIN content_events c USING (idempotency_key)
    CROSS JOIN LATERAL (
        SELECT EXTRACT(EPOCH FROM (d.decided_at - c.occurred_at)) * 1000 AS ms
    ) t
    WHERE d.decided_at >= now() - make_interval(mins => :minutes)
      AND d.reason <> 'incomplete_results'
    GROUP BY c.content_type
    """
)
_MODELS = text(
    """
    SELECT worker, model_name, model_version, count(*) AS n,
           percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_ms
    FROM model_results
    WHERE produced_at >= now() - make_interval(mins => :minutes)
    GROUP BY worker, model_name, model_version
    ORDER BY worker, model_name, model_version
    """
)
_POLICY = text(
    """
    SELECT policy_version, count(*) AS n FROM decisions
    WHERE decided_at >= now() - make_interval(mins => :minutes)
    GROUP BY policy_version ORDER BY n DESC
    """
)


def _round(value: Any) -> float | None:
    return round(float(value), 2) if value is not None else None


async def summary(
    engine: AsyncEngine, *, window_minutes: int
) -> dict[str, Any]:
    params = {"minutes": window_minutes}
    async with engine.connect() as conn:
        decisions = (await conn.execute(_DECISIONS, params)).mappings().all()
        reviews = (await conn.execute(_REVIEWS, params)).mappings().all()
        queue = (await conn.execute(_QUEUE)).mappings().one()
        latency = (await conn.execute(_LATENCY, params)).mappings().all()
        models = (await conn.execute(_MODELS, params)).mappings().all()
        policies = (await conn.execute(_POLICY, params)).mappings().all()

    by_decision: dict[str, int] = {}
    by_reason: dict[str, int] = {}
    for row in decisions:
        by_decision[row["decision"]] = (
            by_decision.get(row["decision"], 0) + row["n"]
        )
        by_reason[row["reason"]] = by_reason.get(row["reason"], 0) + row["n"]
    actions: Counter[str] = Counter()
    # Resolving `review_required` is recorded as an overturn, but it settles an
    # open question instead of contradicting the machine; it says nothing
    # about how often the machine is wrong.
    checked: Counter[str] = Counter()
    for row in reviews:
        actions[row["action"]] += row["n"]
        if not row["undecided"]:
            checked[row["action"]] += row["n"]
    closed = checked["confirm"] + checked["overturn"]
    return {
        "window_minutes": window_minutes,
        "decisions": {
            "total": sum(by_decision.values()),
            "by_decision": by_decision,
            "by_reason": by_reason,
        },
        "reviews": {
            "total": sum(actions.values()),
            "by_action": actions,
            "overturn_rate": (
                round(checked["overturn"] / closed, 4) if closed else None
            ),
        },
        "queue": {
            "unreviewed": int(queue["unreviewed"]),
            "escalated": int(queue["escalated"]),
        },
        "latency_ms": {
            row["content_type"]: {
                "count": int(row["n"]),
                "p50": _round(row["p50"]),
                "p95": _round(row["p95"]),
            }
            for row in latency
        },
        "models": [
            {
                "worker": row["worker"],
                "name": row["model_name"],
                "version": row["model_version"],
                "results": int(row["n"]),
                "inference_p95_ms": _round(row["p95_ms"]),
            }
            for row in models
        ],
        "policies": [
            {"version": row["policy_version"], "decisions": int(row["n"])}
            for row in policies
        ],
    }
