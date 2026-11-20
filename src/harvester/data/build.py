"""Building a derived dataset: run its transform over the input tables, check the result,
archive it, and render the published files (design §17.2 to §17.4).

`build` is the whole step. A build is skipped when one with the same fingerprint already
passed its checks: the fingerprint covers the inputs' contents, the transform and check
SQL, the entry's config, and this module's code, so any of those changing rebuilds.

- Each input's current Parquet file is a table named after its slug, hyphens turned into
  underscores. The transform is plain DuckDB SQL with `spatial` loaded, and must create a
  table named `output`.
- Every check blocks publishing. `columns_documented` always runs: `output` must have
  exactly the columns listed in the entry's `columns:`, so an undocumented column (say,
  a new Airtable field) can't reach the portal by accident.
- `csv` drops geometry; `geojson` and `parquet` keep it. Geometry columns are named `geom`.

No Dagster imports here.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, Protocol, cast

import duckdb

from harvester.config import (
    Check,
    DerivedEntry,
    NotNullCheck,
    RowCountChangeCheck,
    RowCountCheck,
    SqlCheck,
    UniqueCheck,
    group_name,
)
from harvester.data.tables import TableVersion, make_parent
from harvester.data.tables import sql_literal as _literal

GEOM = "geom"


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    detail: str


BuildStatus = Literal["failed", "built", "published"]


@dataclass(frozen=True)
class Build:
    slug: str
    fingerprint: str
    status: BuildStatus
    inputs: dict[str, str]  # input slug -> table file path
    checks: tuple[CheckResult, ...]
    row_count: int | None
    output_path: str | None  # the archived output.parquet; None when the build failed
    skipped: bool = field(default=False, compare=False)  # reused an earlier build

    @property
    def failures(self) -> list[CheckResult]:
        return [check for check in self.checks if not check.passed]


@dataclass(frozen=True)
class Publication:
    """The build that's on the portal now, and the resources its files were uploaded to."""

    fingerprint: str
    row_count: int | None
    resources: dict[str, dict[str, str]]  # output key -> {"id": resource id, "url": ...}


class BuildStore(Protocol):
    def latest_table_version(self, slug: str) -> TableVersion | None: ...
    def passed_build(self, slug: str, fingerprint: str) -> Build | None: ...
    def current_publication(self, slug: str) -> Publication | None: ...
    def add_build(self, build: Build, run_id: str) -> None: ...
    def now(self) -> datetime: ...


def build(
    entry: DerivedEntry,
    *,
    store: BuildStore,
    con: duckdb.DuckDBPyConnection,
    root: str,
    repo: Path,
    run_id: str,
) -> Build:
    """Build `entry` from its inputs' current tables, or reuse the build that already
    passed with the same fingerprint.

    Every attempt is recorded, including one where the transform or a SQL check errors.
    A failed build comes back with status "failed" rather than raising, so the caller can
    commit the record before failing the run.
    """
    inputs: dict[str, TableVersion] = {}
    for slug in entry.inputs:
        version = store.latest_table_version(slug)
        if version is None:
            raise ValueError(f"{entry.slug}: input {slug} has no table yet; load it first")
        inputs[slug] = version
    fp = fingerprint(entry, inputs, repo=repo)
    current = store.current_publication(entry.slug)
    previous = current.row_count if current else None
    if (earlier := store.passed_build(entry.slug, fp)) is not None:
        # The fingerprint fixes every check but row_count_change, which compares with
        # whatever is published now, and that can change after this build passed.
        fresh = [
            _row_count_change(check, earlier.row_count or 0, previous)
            for check in entry.checks
            if isinstance(check, RowCountChangeCheck)
        ]
        if all(check.passed for check in fresh):
            replaced = iter(fresh)
            checks = tuple(
                next(replaced) if c.name == "row_count_change" else c for c in earlier.checks
            )
            return replace(earlier, checks=checks, skipped=True)
        # Otherwise build again, so the failure is checked and recorded like any other.

    paths = {slug: version.path for slug, version in inputs.items()}
    try:
        run_transform(con, entry, inputs, repo=repo)
        checks = tuple(run_checks(con, entry, repo=repo, previous_row_count=previous))
        row_count = _scalar(con, "select count(*) from output")
    except (duckdb.Error, ValueError, OSError) as error:
        # Bad SQL, a value the transform can't cast, a missing `output`: a failed build,
        # recorded like failed checks. Bugs in this code still raise.
        detail = f"{type(error).__name__}: {error}"
        failed = Build(
            entry.slug, fp, "failed", paths, (CheckResult("build", False, detail),), None, None
        )
        store.add_build(failed, run_id)
        return failed
    if not all(check.passed for check in checks):
        failed = Build(entry.slug, fp, "failed", paths, checks, row_count, None)
        store.add_build(failed, run_id)
        return failed

    folder = f"{root.rstrip('/')}/builds/{entry.slug}/{store.now():%Y-%m-%d}-{fp[:12]}"
    output_path = f"{folder}/output.parquet"
    make_parent(output_path)
    con.execute(f"copy output to {_literal(output_path)} (format parquet)")
    built = Build(entry.slug, fp, "built", paths, checks, row_count, output_path)
    store.add_build(built, run_id)
    return built


def fingerprint(entry: DerivedEntry, inputs: Mapping[str, TableVersion], *, repo: Path) -> str:
    """What a build depends on, hashed (design §17.4)."""
    sql_files = [entry.transform, *(c.sql for c in entry.checks if isinstance(c, SqlCheck))]
    parts = {
        "inputs": {slug: inputs[slug].content_hash for slug in entry.inputs},
        "sql": {path: _sha256((repo / path).read_bytes()) for path in sql_files},
        "entry": entry.model_dump(mode="json", include={"columns", "outputs", "checks"}),
        "code": _sha256(Path(__file__).read_bytes()),
    }
    return _sha256(json.dumps(parts, sort_keys=True).encode())


def run_transform(
    con: duckdb.DuckDBPyConnection,
    entry: DerivedEntry,
    inputs: Mapping[str, TableVersion],
    *,
    repo: Path,
) -> None:
    """Register the inputs and run the transform, leaving `output` in `con`."""
    con.execute("install spatial; load spatial")
    for slug in entry.inputs:
        con.execute(
            f"create view {_ident(group_name(slug))} as"
            f" select * from read_parquet({_literal(inputs[slug].path)})"
        )
    con.execute((repo / entry.transform).read_text())
    if not con.execute(
        "select 1 from information_schema.tables where table_name = 'output'"
    ).fetchone():
        raise ValueError(f"{entry.transform} didn't create a table named `output`")


def run_checks(
    con: duckdb.DuckDBPyConnection,
    entry: DerivedEntry,
    *,
    repo: Path,
    previous_row_count: int | None,
) -> list[CheckResult]:
    """Every check on `output`, documented columns first. `previous_row_count` is the
    last published build's, or None if nothing has been published."""
    rows = _scalar(con, "select count(*) from output")
    results = [_columns_documented(con, entry)]
    results += [_check(con, check, rows, repo, previous_row_count) for check in entry.checks]
    return results


def render(con: duckdb.DuckDBPyConnection, fmt: str) -> bytes:
    """`output` as one published file format."""
    if fmt == "geojson":
        return _geojson(con)
    with tempfile.TemporaryDirectory() as scratch:
        path = Path(scratch) / f"output.{fmt}"
        if fmt == "csv":
            select = (
                f"select * exclude ({GEOM}) from output"
                if GEOM in _columns(con)
                else ("select * from output")
            )
            con.execute(f"copy ({select}) to {_literal(str(path))} (header, delimiter ',')")
        elif fmt == "parquet":
            con.execute(f"copy output to {_literal(str(path))} (format parquet)")
        else:
            raise ValueError(f"unknown output format {fmt!r}")
        return path.read_bytes()


def data_dictionary(con: duckdb.DuckDBPyConnection, entry: DerivedEntry) -> bytes:
    """A CSV of column, type, and description, published beside the data (§17.5)."""
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow(["column", "type", "description"])
    for name, kind in con.execute(
        "select column_name, data_type from information_schema.columns"
        " where table_name = 'output' order by ordinal_position"
    ).fetchall():
        writer.writerow([name, kind, " ".join(entry.columns.get(name, "").split())])
    return out.getvalue().encode()


# --- Checks -------------------------------------------------------------------------------


def _columns_documented(con: duckdb.DuckDBPyConnection, entry: DerivedEntry) -> CheckResult:
    actual, documented = set(_columns(con)), set(entry.columns)
    problems: list[str] = []
    if undocumented := sorted(actual - documented):
        problems.append(f"undocumented: {', '.join(undocumented)}")
    if missing := sorted(documented - actual):
        problems.append(f"documented but not in output: {', '.join(missing)}")
    return CheckResult("columns_documented", not problems, "; ".join(problems) or "ok")


def _check(
    con: duckdb.DuckDBPyConnection,
    check: Check,
    rows: int,
    repo: Path,
    previous: int | None,
) -> CheckResult:
    if isinstance(check, RowCountCheck):
        low, high = check.row_count.min, check.row_count.max
        passed = (low is None or rows >= low) and (high is None or rows <= high)
        return CheckResult("row_count", passed, f"{rows} rows (min {low}, max {high})")
    if isinstance(check, NotNullCheck):
        nulls = {
            col: _scalar(con, f"select count(*) from output where {_ident(col)} is null")
            for col in check.not_null
        }
        bad = {col: n for col, n in nulls.items() if n}
        return CheckResult("not_null", not bad, f"nulls: {bad}" if bad else "ok")
    if isinstance(check, UniqueCheck):
        cols = ", ".join(_ident(col) for col in check.unique)
        repeats = _scalar(
            con,
            f"select count(*) from (select {cols} from output group by all having count(*) > 1)",
        )
        return CheckResult("unique", not repeats, f"{repeats} repeated values" if repeats else "ok")
    if isinstance(check, RowCountChangeCheck):
        return _row_count_change(check, rows, previous)
    # The only check type left is SqlCheck: a query that returns rows has found a problem.
    found = con.execute((repo / check.sql).read_text()).fetchmany(5)
    detail = f"returned rows, e.g. {found}" if found else "ok"
    return CheckResult(f"sql: {check.sql}", not found, detail)


def _row_count_change(check: RowCountChangeCheck, rows: int, previous: int | None) -> CheckResult:
    if not previous:
        return CheckResult("row_count_change", True, "no published build to compare with")
    change = abs(rows - previous) / previous * 100
    passed = change <= check.row_count_change.max_pct
    detail = f"{previous} → {rows} rows ({change:.1f}%, max {check.row_count_change.max_pct}%)"
    return CheckResult("row_count_change", passed, detail)


# --- Helpers ------------------------------------------------------------------------------


def _geojson(con: duckdb.DuckDBPyConnection) -> bytes:
    """A FeatureCollection. Built here rather than through GDAL, which keeps output the
    same on every machine; a row with no geometry is a feature with `geometry: null`."""
    names = [name for name in _columns(con) if name != GEOM]
    if GEOM not in _columns(con):
        raise ValueError("geojson output needs a `geom` column")
    select = ", ".join([f"st_asgeojson({GEOM})", *(_ident(n) for n in names)])
    features = [
        {
            "type": "Feature",
            "geometry": json.loads(row[0]) if row[0] else None,
            "properties": dict(zip(names, (_jsonable(v) for v in row[1:]), strict=True)),
        }
        for row in con.execute(f"select {select} from output").fetchall()
    ]
    collection = {"type": "FeatureCollection", "features": features}
    return json.dumps(collection, ensure_ascii=False).encode()


def _jsonable(value: Any) -> Any:
    return value if value is None or isinstance(value, (str, int, float, bool)) else str(value)


def _columns(con: duckdb.DuckDBPyConnection) -> list[str]:
    return [
        cast(str, row[0])
        for row in con.execute(
            "select column_name from information_schema.columns"
            " where table_name = 'output' order by ordinal_position"
        ).fetchall()
    ]


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _scalar(con: duckdb.DuckDBPyConnection, sql: str) -> int:
    row = con.execute(sql).fetchone()
    assert row is not None
    return int(row[0])


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'
