"""The store against the real database, as the pipeline's `harvester` role.

    set -a; . ./.env; set +a; uv run pytest -m db

Every test runs inside a transaction that is always rolled back. Nothing is left in
the database. Slugs are prefixed `zz-test-` all the same, in case a rollback ever fails.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import psycopg
import pytest
from merge_helpers import rec, res

from harvester import maintenance
from harvester.data.build import Build, CheckResult
from harvester.data.tables import TableVersion
from harvester.merge.plan import build_plan
from harvester.staleness import next_status
from harvester.store.harvest import HarvestStore

pytestmark = [
    pytest.mark.db,
    pytest.mark.skipif(not os.environ.get("DATABASE_URL"), reason="set DATABASE_URL"),
]

SLUG = "zz-test-store"
RUN = "zz-test-run"
RECORD_ID = "00000000-0000-4000-8000-0000000000aa"


@pytest.fixture
def conn() -> Iterator[psycopg.Connection[Any]]:
    """A connection as the pipeline's role, inside a transaction that's always rolled back."""
    with (
        psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=15) as conn,
        conn.transaction(force_rollback=True),
    ):
        yield conn


@pytest.fixture
def store(conn: psycopg.Connection[Any]) -> HarvestStore:
    return HarvestStore(conn)


def test_binding_round_trip_and_is_permanent(store: HarvestStore) -> None:
    assert store.binding(SLUG) is None
    store.bind(SLUG, RECORD_ID, RUN)
    assert store.binding(SLUG) == RECORD_ID
    with pytest.raises(psycopg.errors.UniqueViolation):
        store.bind("zz-test-other", RECORD_ID, RUN)  # one record, two slugs


def test_snapshot_round_trip_and_skips_unchanged(store: HarvestStore) -> None:
    assert store.latest_snapshot(SLUG) is None
    v1 = rec({"title": "T", "tags": ("a", "b")}, {"k": res("https://x/a.csv", "A")}, {"S": "s"})
    assert store.advance_snapshot(SLUG, RUN, v1)
    assert store.latest_snapshot(SLUG) == v1
    assert not store.advance_snapshot(SLUG, RUN, v1)  # unchanged upstream: no new row
    v2 = rec({"title": "T2", "tags": ("a", "b")}, {"k": res("https://x/a.csv", "A")}, {"S": "s"})
    assert store.advance_snapshot(SLUG, RUN, v2)
    assert store.latest_snapshot(SLUG) == v2


def test_decisions_and_open_conflicts(store: HarvestStore) -> None:
    base = rec({"title": "Upstream"}, {"k": res("u", "Old")})
    ours = rec({"title": "Curated"}, {"k": res("u", "Old")})
    theirs = rec({"title": "Upstream, revised"}, {"k": res("u", "New")})
    plan = build_plan(base=base, ours=ours, theirs=theirs)

    store.record_decisions(SLUG, RUN, plan, dry_run=True)
    assert store.open_conflicts(SLUG) == []  # dry runs never open conflicts

    rows = store.record_decisions(SLUG, RUN, plan, dry_run=False)
    assert rows == 1 + 1 + 3  # title, the resource, its three fields
    [conflict] = store.open_conflicts(SLUG)
    assert (conflict["field"], conflict["ours"], conflict["theirs"]) == (
        "title",
        "Curated",
        "Upstream, revised",
    )

    # A later run that converges closes the conflict.
    settled = build_plan(base=theirs, ours=theirs, theirs=theirs)
    store.record_decisions(SLUG, RUN, settled, dry_run=False)
    assert store.open_conflicts(SLUG) == []


def test_raw_fetch_records_failures_and_timeouts(
    store: HarvestStore, conn: psycopg.Connection[Any]
) -> None:
    store.record_fetch(SLUG, RUN, http_status=200, duration_ms=120, payload={"id": "abcd-1234"})
    store.record_fetch(SLUG, RUN, http_status=404, duration_ms=50, payload=None)
    store.record_fetch(
        SLUG, RUN, http_status=None, duration_ms=30000, payload=None, error="ReadTimeout"
    )
    rows = conn.execute(
        "select http_status, payload, error from harvest.raw_fetch where slug = %s order by id",
        (SLUG,),
    ).fetchall()
    assert rows == [
        (200, {"id": "abcd-1234"}, None),
        (404, None, None),
        (None, None, "ReadTimeout"),
    ]


def test_source_status_round_trip(store: HarvestStore) -> None:
    now = store.now()
    first = next_status(None, 404, now - timedelta(days=15))
    store.save_source_status(SLUG, first)
    second = next_status(store.source_status(SLUG), 404, now)
    store.save_source_status(SLUG, second)
    saved = store.source_status(SLUG)
    assert saved == second
    assert saved is not None and saved.due_for_stale_mark(now)


def test_maintenance_clears_old_payloads_but_keeps_rows(
    store: HarvestStore, conn: psycopg.Connection[Any]
) -> None:
    store.record_fetch(SLUG, RUN, http_status=200, duration_ms=1, payload={"old": True})
    store.record_fetch(SLUG, RUN, http_status=200, duration_ms=1, payload={"new": True})
    conn.execute(
        "update harvest.raw_fetch set fetched_at = now() - interval '91 days'"
        " where slug = %s and payload ? 'old'",
        (SLUG,),
    )
    cleared = maintenance.clear_old_payloads(conn)
    assert cleared >= 1
    rows = conn.execute(
        "select payload from harvest.raw_fetch where slug = %s order by id", (SLUG,)
    ).fetchall()
    assert rows == [(None,), ({"new": True},)]  # both rows kept, and only the old body cleared


def test_reset_deletes_a_slugs_snapshots_only(store: HarvestStore) -> None:
    store.advance_snapshot(SLUG, RUN, rec({"title": "a"}))
    store.advance_snapshot(SLUG, RUN, rec({"title": "b"}))
    store.advance_snapshot("zz-test-other", RUN, rec({"title": "c"}))
    assert store.delete_snapshots(SLUG) == 2
    assert store.latest_snapshot(SLUG) is None
    assert store.latest_snapshot("zz-test-other") is not None


def test_table_version_round_trip(store: HarvestStore) -> None:
    assert store.latest_table_version(SLUG) is None
    first = TableVersion(
        SLUG, "s3://harvest-data/tables/zz-test-store/a.parquet", "h1", "s1", 2, ("a", "b")
    )
    second = TableVersion(
        SLUG, "s3://harvest-data/tables/zz-test-store/b.parquet", "h2", "s2", 3, ("a",)
    )
    store.add_table_version(first, RUN)
    store.add_table_version(second, RUN)
    assert store.latest_table_version(SLUG) == second


def test_build_round_trip(store: HarvestStore) -> None:
    checks = (CheckResult("row_count", True, "2 rows"),)
    failed = Build(SLUG, "fp1", "failed", {"in": "s3://x/a.parquet"}, checks, 2, None)
    built = Build(SLUG, "fp1", "built", {"in": "s3://x/a.parquet"}, checks, 2, "s3://x/o.parquet")
    store.add_build(failed, RUN)
    assert store.passed_build(SLUG, "fp1") is None  # a failure is never reused
    store.add_build(built, RUN)
    assert store.passed_build(SLUG, "fp1") == built
    assert store.passed_build(SLUG, "fp2") is None
    assert store.current_publication(SLUG) is None


def test_current_publication_is_the_latest_published_not_the_latest_built(
    store: HarvestStore,
) -> None:
    a = Build(SLUG, "fpA", "built", {}, (), 100, "s3://x/a.parquet")
    b = Build(SLUG, "fpB", "built", {}, (), 10, "s3://x/b.parquet")
    store.add_build(a, RUN)
    store.add_build(b, RUN)
    assert store.current_publication(SLUG) is None
    store.mark_published(SLUG, "fpB", {"csv": {"id": "r1", "url": "u1"}})
    published = store.current_publication(SLUG)
    assert published is not None and published.row_count == 10
    # A's inputs come back: the older build is published again and becomes current.
    store.mark_published(SLUG, "fpA", {"csv": {"id": "r1", "url": "u2"}})
    current = store.current_publication(SLUG)
    assert current is not None
    assert (current.fingerprint, current.row_count, current.resources) == (
        "fpA",
        100,
        {"csv": {"id": "r1", "url": "u2"}},
    )
    with pytest.raises(ValueError, match="no passed build"):
        store.mark_published(SLUG, "missing", {})
