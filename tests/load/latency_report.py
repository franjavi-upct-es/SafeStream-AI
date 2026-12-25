# tests/load/latency_report.py
"""Latency report from `model_results` and `decisions`.

Per worker, over a recent window:

* inference   -- `latency_ms`, model time inside the worker;
* end_to_end  -- `produced_at - source_occurred_at`: from the moment the
                 content event was created to the moment its result was
                 produced (queueing, media fetch and persistence included).

Per content type (rows `decision:text`, `decision:image`), the SLO itself:

* end_to_end  -- `decided_at - source_occurred_at`: event to final decision,
                 including the join in decision-engine. Decisions that timed
                 out are reported separately (`timed_out`), since their
                 latency is the policy timeout by construction.

    make latency                         # Markdown table, last 60 minutes
    python tests/load/latency_report.py --since-minutes 10 --json

Connects with POSTGRES_* and the host port from `.env` (exported by make).
"""

import argparse
import asyncio
import json
import os
import sys
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from safestream_db.settings import DatabaseSettings

QUERY = text(
    """
    SELECT
      worker,
      count(*)                                                    AS results,
      percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms)    AS inference_p50,
      percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)    AS inference_p95,
      percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms)    AS inference_p99,
      percentile_cont(0.50) WITHIN GROUP (ORDER BY e2e_ms)        AS end_to_end_p50,
      percentile_cont(0.95) WITHIN GROUP (ORDER BY e2e_ms)        AS end_to_end_p95,
      percentile_cont(0.99) WITHIN GROUP (ORDER BY e2e_ms)        AS end_to_end_p99
    FROM (
      SELECT worker, latency_ms,
             EXTRACT(EPOCH FROM (produced_at - source_occurred_at)) * 1000 AS e2e_ms
      FROM model_results
      WHERE produced_at >= now() - make_interval(mins => :minutes)
    ) AS recent
    GROUP BY worker
    UNION ALL
    SELECT
      'decision:' || content_type                                 AS worker,
      count(*)                                                    AS results,
      NULL, NULL, NULL,
      percentile_cont(0.50) WITHIN GROUP (ORDER BY e2e_ms),
      percentile_cont(0.95) WITHIN GROUP (ORDER BY e2e_ms),
      percentile_cont(0.99) WITHIN GROUP (ORDER BY e2e_ms)
    FROM (
      SELECT CASE WHEN d.model_versions @> '[{"worker": "cv"}]'
                    OR d.missing_workers ? 'cv'
                  THEN 'image' ELSE 'text' END AS content_type,
             EXTRACT(EPOCH FROM (d.decided_at - r.occurred_at)) * 1000 AS e2e_ms
      FROM decisions d
      JOIN LATERAL (
        SELECT min(source_occurred_at) AS occurred_at
        FROM model_results m WHERE m.idempotency_key = d.idempotency_key
      ) r ON r.occurred_at IS NOT NULL
      WHERE d.decided_at >= now() - make_interval(mins => :minutes)
        AND d.reason <> 'incomplete_results'
    ) AS decided
    GROUP BY content_type
    ORDER BY worker
    """
)

TIMED_OUT = text(
    """
    SELECT count(*) FROM decisions
    WHERE reason = 'incomplete_results'
      AND decided_at >= now() - make_interval(mins => :minutes)
    """
)

# Local SLO baseline (ARCHITECTURE.md section 1): event-to-decision p95.
# Worker rows keep the Phase 2 bound (result produced within the budget).
SLO_P95_MS = {
    "nlp": 800.0,
    "cv": 1500.0,
    "embedding": 800.0,
    "decision:text": 800.0,
    "decision:image": 1500.0,
}


def host_settings() -> DatabaseSettings:
    """Owner credentials, reached through the published host port."""
    return DatabaseSettings(
        host=os.environ["HOST_BIND_ADDRESS"],
        port=int(os.environ["POSTGRES_HOST_PORT"]),
        db=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],  # type: ignore[arg-type]
    )


async def collect(
    settings: DatabaseSettings, minutes: int
) -> tuple[list[dict[str, Any]], int]:
    engine = create_async_engine(settings.url())
    try:
        async with engine.connect() as conn:
            rows = (
                (await conn.execute(QUERY, {"minutes": minutes}))
                .mappings()
                .all()
            )
            timed_out = int(
                await conn.scalar(TIMED_OUT, {"minutes": minutes}) or 0
            )
    finally:
        await engine.dispose()
    report = []
    for row in rows:
        item = {
            k: (round(float(v), 1) if isinstance(v, float) else v)
            for k, v in row.items()
        }
        slo = SLO_P95_MS.get(str(item["worker"]))
        item["slo_p95_ms"] = slo
        item["within_slo"] = slo is not None and item["end_to_end_p95"] <= slo
        report.append(item)
    return report, timed_out


def markdown(
    report: list[dict[str, Any]], timed_out: int, minutes: int
) -> str:
    if not report:
        return f"No results in the last {minutes} minutes."
    lines = [
        f"Latency over the last {minutes} minutes (ms)",
        "",
        "| worker | results | inference p50 | p95 | p99 | end-to-end p50 | p95 | p99 | SLO p95 | within SLO |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |",
    ]
    for r in report:
        lines.append(
            f"| {r['worker']} | {r['results']} | {r['inference_p50']} | {r['inference_p95']} "
            f"| {r['inference_p99']} | {r['end_to_end_p50']} | {r['end_to_end_p95']} "
            f"| {r['end_to_end_p99']} | {r['slo_p95_ms']} | {'yes' if r['within_slo'] else 'NO'} |"
        )
    lines += [
        "",
        f"Decisions that timed out (incomplete_results): {timed_out}",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="latency_report")
    parser.add_argument("--since-minutes", type=int, default=60)
    parser.add_argument(
        "--json", action="store_true", help="print JSON instead of Markdown"
    )
    args = parser.parse_args(argv)
    report, timed_out = asyncio.run(
        collect(host_settings(), args.since_minutes)
    )
    print(
        json.dumps({"rows": report, "timed_out": timed_out}, indent=2)
        if args.json
        else markdown(report, timed_out, args.since_minutes)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
