"""Weekly cleanup that keeps the database within the Supabase Free plan's limits.

- Raw Socrata responses are cleared after 90 days, keeping the rows: each daily check
  stores the full response (roughly 100 MB a year uncompressed), and they can't be
  deduplicated because view counts change daily. 90 days is enough to re-map recent
  history after a mapping change. Status and timing history is kept.
- Dagster's own run history is deleted after 30 days.
  It grows about 0.13 MB per dataset per run.
  At about 60 datasets, 180 days would pass the Free plan's 500 MB.

Snapshots and merge decisions are small and kept indefinitely: they are the record of
every upstream change and every decision made about it.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import psycopg

RAW_PAYLOAD_DAYS = 90
RUN_HISTORY_DAYS = 30


def clear_old_payloads(conn: psycopg.Connection[Any], days: int = RAW_PAYLOAD_DAYS) -> int:
    cursor = conn.execute(
        "update harvest.raw_fetch set payload = null"
        " where payload is not null and fetched_at < now() - make_interval(days => %s)",
        (days,),
    )
    return cursor.rowcount


def delete_old_runs(now: datetime, days: int = RUN_HISTORY_DAYS) -> int:
    """Delete Dagster runs older than `days`. Uses the instance configured by DAGSTER_HOME."""
    import dagster as dg  # imported here so the rest of the CLI doesn't load Dagster

    instance = dg.DagsterInstance.get()
    cutoff = now - timedelta(days=days)
    records = instance.get_run_records(filters=dg.RunsFilter(created_before=cutoff))
    for record in records:
        instance.delete_run(record.dagster_run.run_id)
    return len(records)
