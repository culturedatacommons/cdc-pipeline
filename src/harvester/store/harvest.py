"""Read and write the `harvest` schema.

`HarvestStore` wraps a psycopg connection and never commits: the caller chooses the
transaction, so a step can make "write to the portal, then advance the snapshot" one
unit, and tests can roll everything back.

Pipeline code connects as the `harvester` role, which can read and write rows here but
can't change table structure.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import datetime
from typing import Any, cast

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from harvester.data.build import Build, CheckResult, Publication
from harvester.data.tables import TableVersion
from harvester.merge.normalize import Record, Resource
from harvester.merge.plan import Plan
from harvester.staleness import SourceStatus


def record_hash(record: Record) -> str:
    canonical = json.dumps(record.to_json(), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def _jsonable(value: Any) -> Any:
    """Normalized values hold tuples and Resource objects; JSON needs lists and dicts."""
    if isinstance(value, tuple):
        return [_jsonable(v) for v in cast(tuple[Any, ...], value)]
    if isinstance(value, Mapping):
        return {str(k): _jsonable(v) for k, v in cast(Mapping[Any, Any], value).items()}
    if isinstance(value, Resource):
        return {"url": value.url, "fields": dict(value.fields)}
    return value


def _json(value: Any) -> Jsonb | None:
    return None if value is None else Jsonb(_jsonable(value))


class HarvestStore:
    def __init__(self, conn: psycopg.Connection[Any]) -> None:
        self._conn = conn

    # --- Bindings --------------------------------------------------------------------

    def binding(self, slug: str) -> str | None:
        row = self._conn.execute(
            "select record_id from harvest.binding where slug = %s", (slug,)
        ).fetchone()
        return str(row[0]) if row else None

    def bind(self, slug: str, record_id: str, run_id: str) -> None:
        """Record which portal record a slug writes to. A binding never changes: binding a
        slug to a different record, or a record to a second slug, raises."""
        self._conn.execute(
            "insert into harvest.binding (slug, record_id, run_id) values (%s, %s, %s)",
            (slug, record_id, run_id),
        )

    # --- Source responses ------------------------------------------------------------

    def record_fetch(
        self,
        slug: str,
        run_id: str,
        *,
        http_status: int | None,
        duration_ms: int | None,
        payload: Mapping[str, Any] | None,
        error: str | None = None,
    ) -> None:
        """Record one fetch. With no HTTP response (a timeout, a refused connection),
        `http_status` is None and `error` names what happened."""
        self._conn.execute(
            "insert into harvest.raw_fetch"
            " (slug, run_id, http_status, duration_ms, payload, error)"
            " values (%s, %s, %s, %s, %s, %s)",
            (slug, run_id, http_status, duration_ms, _json(payload), error),
        )

    # --- Snapshots ---------------------------------------------------------------------

    def latest_snapshot(self, slug: str) -> Record | None:
        """The merge's base: what upstream said at the last successful sync."""
        row = self._conn.execute(
            "select record from harvest.upstream_snapshot where slug = %s order by id desc limit 1",
            (slug,),
        ).fetchone()
        return Record.from_json(row[0]) if row else None

    def advance_snapshot(self, slug: str, run_id: str, theirs: Record) -> bool:
        """Record upstream's state after a successful sync.

        Only upstream (theirs) is ever stored, never the merged result. A row is appended
        only when upstream changed, so the table is an exact history of upstream changes.
        Returns whether a row was written.
        """
        digest = record_hash(theirs)
        latest = self._conn.execute(
            "select record_hash from harvest.upstream_snapshot"
            " where slug = %s order by id desc limit 1",
            (slug,),
        ).fetchone()
        if latest and latest[0] == digest:
            return False
        self._conn.execute(
            "insert into harvest.upstream_snapshot (slug, run_id, record, record_hash)"
            " values (%s, %s, %s, %s)",
            (slug, run_id, Jsonb(theirs.to_json()), digest),
        )
        return True

    def delete_snapshots(self, slug: str) -> int:
        """Forget upstream history for a slug, so its next run is a cold start and adopts
        the portal as it is. For after a portal restore, when the record went back to
        older values that would otherwise look like curator edits."""
        cursor = self._conn.execute(
            "delete from harvest.upstream_snapshot where slug = %s", (slug,)
        )
        return cursor.rowcount

    # --- Decisions -----------------------------------------------------------------------

    def record_decisions(self, slug: str, run_id: str, plan: Plan, *, dry_run: bool) -> int:
        """One row per governed field, per resource, and per resource field. Dry runs are
        recorded too, flagged, so a planned change can be reviewed with a query.

        Read decisions together with `mode`. On cold start, an upstream resource missing
        from the portal is recorded as `add` but not applied: the seed report lists it for
        review.
        """
        rows: list[tuple[Any, ...]] = []

        def add(field: str, decision: str, base: Any, ours: Any, theirs: Any, result: Any) -> None:
            rows.append(
                (
                    slug,
                    run_id,
                    plan.mode.value,
                    field,
                    decision,
                    _json(base),
                    _json(ours),
                    _json(theirs),
                    _json(result),
                    dry_run,
                )
            )

        for d in plan.fields:
            add(d.field, d.decision.value, d.base, d.ours, d.theirs, d.result)
        for r in plan.resources:
            add(f"resource:{r.key}", r.action.value, None, None, None, None)
            for d in r.fields:
                add(
                    f"resource:{r.key}:{d.field}",
                    d.decision.value,
                    d.base,
                    d.ours,
                    d.theirs,
                    d.result,
                )

        with self._conn.cursor() as cursor:
            cursor.executemany(
                "insert into harvest.merge_decision"
                " (slug, run_id, mode, field, decision, base, ours, theirs, result, dry_run)"
                " values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                rows,
            )
        return len(rows)

    def open_conflicts(self, slug: str | None = None) -> list[dict[str, Any]]:
        query = (
            "select slug, field, base, ours, theirs, decided_at, run_id from harvest.open_conflicts"
        )
        params: tuple[Any, ...] = ()
        if slug is not None:
            query += " where slug = %s"
            params = (slug,)
        with self._conn.cursor(row_factory=dict_row) as cursor:
            return cursor.execute(query + " order by slug, field", params).fetchall()

    # --- Source status -------------------------------------------------------------------

    def source_status(self, slug: str) -> SourceStatus | None:
        row = self._conn.execute(
            "select last_status, last_checked_at, failing_since, marked_stale_at"
            " from harvest.source_status where slug = %s",
            (slug,),
        ).fetchone()
        return SourceStatus(*row) if row else None

    def all_source_statuses(self) -> dict[str, SourceStatus]:
        rows = self._conn.execute(
            "select slug, last_status, last_checked_at, failing_since, marked_stale_at"
            " from harvest.source_status order by slug"
        ).fetchall()
        return {row[0]: SourceStatus(*row[1:]) for row in rows}

    def save_source_status(self, slug: str, status: SourceStatus) -> None:
        self._conn.execute(
            "insert into harvest.source_status"
            " (slug, last_status, last_checked_at, failing_since, marked_stale_at)"
            " values (%s, %s, %s, %s, %s)"
            " on conflict (slug) do update set"
            " last_status = excluded.last_status,"
            " last_checked_at = excluded.last_checked_at,"
            " failing_since = excluded.failing_since,"
            " marked_stale_at = excluded.marked_stale_at",
            (
                slug,
                status.last_status,
                status.last_checked_at,
                status.failing_since,
                status.marked_stale_at,
            ),
        )

    # --- Input tables ------------------------------------------------------------------

    def latest_table_version(self, slug: str) -> TableVersion | None:
        row = self._conn.execute(
            "select slug, path, content_hash, change_signal, row_count, columns"
            " from harvest.table_version where slug = %s order by id desc limit 1",
            (slug,),
        ).fetchone()
        if row is None:
            return None
        return TableVersion(row[0], row[1], row[2], row[3], row[4], tuple(row[5]))

    def add_table_version(self, version: TableVersion, run_id: str) -> None:
        self._conn.execute(
            "insert into harvest.table_version"
            " (slug, run_id, path, content_hash, change_signal, row_count, columns)"
            " values (%s, %s, %s, %s, %s, %s, %s)",
            (
                version.slug,
                run_id,
                version.path,
                version.content_hash,
                version.change_signal,
                version.row_count,
                list(version.columns),
            ),
        )

    # --- Builds ------------------------------------------------------------------------

    def passed_build(self, slug: str, fingerprint: str) -> Build | None:
        """The latest build with this fingerprint that passed its checks, if any."""
        row = self._conn.execute(
            "select slug, fingerprint, status, inputs, checks, row_count, output_path"
            " from harvest.build where slug = %s and fingerprint = %s"
            " and status in ('built', 'published') order by id desc limit 1",
            (slug, fingerprint),
        ).fetchone()
        if row is None:
            return None
        checks = tuple(CheckResult(**check) for check in row[4])
        return Build(row[0], row[1], row[2], row[3], checks, row[5], row[6])

    def published_row_count(self, slug: str) -> int | None:
        """The row count of the build now on the portal, for `row_count_change`."""
        publication = self.current_publication(slug)
        return publication.row_count if publication else None

    def current_publication(self, slug: str) -> Publication | None:
        """The build on the portal now: the one published most recently, which isn't
        always the newest build (an older one can come back when inputs revert)."""
        row = self._conn.execute(
            "select fingerprint, row_count, resources from harvest.build"
            " where slug = %s and status = 'published' order by published_at desc limit 1",
            (slug,),
        ).fetchone()
        return Publication(row[0], row[1], row[2] or {}) if row else None

    def mark_published(
        self, slug: str, fingerprint: str, resources: Mapping[str, Mapping[str, str]]
    ) -> None:
        """Record that the build with this fingerprint is now on the portal."""
        updated = self._conn.execute(
            # clock_timestamp, not now(): now() is fixed for the transaction, so two
            # publications in one transaction would tie for "current".
            "update harvest.build set status = 'published',"
            " published_at = clock_timestamp(), resources = %s"
            " where id = (select id from harvest.build where slug = %s and fingerprint = %s"
            " and status in ('built', 'published') order by id desc limit 1)",
            (Jsonb(dict(resources)), slug, fingerprint),
        ).rowcount
        if updated != 1:
            raise ValueError(f"{slug}: no passed build with fingerprint {fingerprint}")

    def add_build(self, build: Build, run_id: str) -> None:
        self._conn.execute(
            "insert into harvest.build"
            " (slug, run_id, fingerprint, status, inputs, checks, row_count, output_path)"
            " values (%s, %s, %s, %s, %s, %s, %s, %s)",
            (
                build.slug,
                run_id,
                build.fingerprint,
                build.status,
                Jsonb(build.inputs),
                Jsonb([check.__dict__ for check in build.checks]),
                build.row_count,
                build.output_path,
            ),
        )

    def now(self) -> datetime:
        """When the current transaction started, by the database's clock.

        Postgres returns the same time for every call within one transaction, so all of a
        step's timestamps agree.
        """
        row = self._conn.execute("select now()").fetchone()
        assert row is not None
        return cast(datetime, row[0])
