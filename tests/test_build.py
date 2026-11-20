"""The transform runner and checks, run on the real Queens Arts transform.

`QUEENS_ARTS` is the entry from datasets.yml, which has no license yet; tests that need
a variation of it change a copy.
"""

from __future__ import annotations

import copy
import csv
import io
import json
from pathlib import Path
from typing import Any

import duckdb
import pytest
from fakes import FakeStore

from harvester.config import AirtableSource, Config, DerivedEntry, InputEntry, load_config
from harvester.data.build import (
    Build,
    build,
    data_dictionary,
    render,
    run_checks,
    run_transform,
)
from harvester.data.tables import TableVersion, connect, load_table, rows_hash
from harvester.sources.airtable import ID_COLUMN

REPO = Path(__file__).resolve().parents[1]
CONFIG = load_config(REPO / "datasets.yml")
INPUT = CONFIG.entry("queens-arts-organizations-airtable")
assert isinstance(INPUT, InputEntry) and isinstance(INPUT.source, AirtableSource)
FIELDS = INPUT.source.fields

QUEENS_ARTS = CONFIG.entry("queens-arts-organizations").model_dump(mode="json")


def airtable_row(record_id: str, **values: Any) -> dict[str, Any]:
    """A row as `fetch_rows` returns it: every listed field, None unless given."""
    return {ID_COLUMN: record_id, **dict.fromkeys(FIELDS), **values}


ROWS = [
    airtable_row(
        "recA",
        **{
            "Org Name": "Example Arts Center ",  # trailing space, as Airtable sometimes has
            "Tags": "Gallery",
            "Venue Spaces": "Gallery; Studio ",
            "Online Presence": "Instagram ; Website",
            "Physical Address": "Yes",
            "Does your venue accept booking requests?": "Yes ",
            "Founded": 1979,
            "Latitude": 40.75,
            "Longitude": -73.83,
        },
    ),
    airtable_row("recB", **{"Org Name": "Sample Ensemble", "Physical Address": "No"}),
]


def derived(**changes: Any) -> DerivedEntry:
    raw = CONFIG.model_dump(mode="json")
    raw["datasets"] = [INPUT.model_dump(mode="json"), {**copy.deepcopy(QUEENS_ARTS), **changes}]
    entry = Config.model_validate(raw).entry("queens-arts-organizations")
    assert isinstance(entry, DerivedEntry)
    return entry


def built(tmp_path: Path, rows: list[dict[str, Any]] = ROWS, entry: DerivedEntry | None = None):  # type: ignore[no-untyped-def]
    entry = entry or derived()
    con = connect()
    version, _ = load_table(
        INPUT.slug,
        rows,
        change_signal=rows_hash(rows),
        store=FakeStore(),
        con=con,
        root=str(tmp_path),
        run_id="run-1",
    )
    inputs: dict[str, TableVersion] = {INPUT.slug: version}
    run_transform(con, entry, inputs, repo=REPO)
    return con, entry


def test_queens_arts_transform_passes_every_check(tmp_path: Path) -> None:
    con, entry = built(tmp_path)
    results = run_checks(con, entry, repo=REPO, previous_row_count=None)
    assert [(r.name, r.passed) for r in results] == [
        ("columns_documented", True),
        ("row_count", True),
        ("not_null", True),
        ("unique", True),
        ("row_count_change", True),
    ]


def test_queens_arts_values_are_tidied(tmp_path: Path) -> None:
    con, _ = built(tmp_path)
    center, ensemble = con.execute(
        "select venue_spaces, online_presence, has_physical_address, accepts_booking_requests,"
        " category, st_astext(geom) from output order by org_name"
    ).fetchall()
    assert center == (
        "Gallery; Studio",
        "Instagram; Website",
        True,
        True,
        "Gallery",
        "POINT (-73.83 40.75)",
    )
    assert ensemble == (None, None, False, None, None, None)


def test_outputs(tmp_path: Path) -> None:
    con, entry = built(tmp_path)
    rows = list(csv.DictReader(io.StringIO(render(con, "csv").decode())))
    assert len(rows) == 2
    assert "geom" not in rows[0]  # csv drops geometry
    assert "airtable_id" not in rows[0]  # an internal key, never published
    assert rows[0]["org_name"] == "Example Arts Center"

    collection = json.loads(render(con, "geojson"))
    center, ensemble = sorted(collection["features"], key=lambda f: f["properties"]["org_name"])
    assert center["geometry"] == {"type": "Point", "coordinates": [-73.83, 40.75]}
    assert center["properties"]["founded"] == 1979
    assert center["properties"]["has_physical_address"] is True
    assert "geom" not in center["properties"]
    assert "airtable_id" not in center["properties"]
    assert ensemble["geometry"] is None  # kept, without a location

    path = tmp_path / "out.parquet"
    path.write_bytes(render(con, "parquet"))
    assert duckdb.execute(f"select count(*) from '{path}'").fetchone() == (2,)

    dictionary = list(csv.DictReader(io.StringIO(data_dictionary(con, entry).decode())))
    assert [d["column"] for d in dictionary][:2] == ["org_name", "category"]
    assert dictionary[-1] == {
        "column": "geom",
        "type": "GEOMETRY",
        "description": " ".join(entry.columns["geom"].split()),
    }


def test_undocumented_column_blocks_the_build(tmp_path: Path) -> None:
    columns = {k: v for k, v in QUEENS_ARTS["columns"].items() if k != "email"}
    columns["retired"] = "A column the transform no longer makes."
    con, entry = built(tmp_path, entry=derived(columns=columns))
    [documented, *_] = run_checks(con, entry, repo=REPO, previous_row_count=None)
    assert not documented.passed
    assert documented.detail == "undocumented: email; documented but not in output: retired"


def test_failing_checks_say_why(tmp_path: Path) -> None:
    rows = [*ROWS, airtable_row("recC"), airtable_row("recD")]  # two unnamed, unaddressed rows
    sql = tmp_path / "check.sql"
    sql.write_text("select org_name from output where founded < 1900")
    rows[0]["Founded"] = 1850
    entry = derived(
        checks=[
            {"row_count": {"max": 3}},
            {"not_null": ["org_name"]},
            {"unique": ["org_name", "street"]},
            {"row_count_change": {"max_pct": 10}},
            {"sql": str(sql)},
        ]
    )
    con, entry = built(tmp_path, rows, entry)
    results = {r.name: r for r in run_checks(con, entry, repo=REPO, previous_row_count=2)}
    assert not any(r.passed for name, r in results.items() if name != "columns_documented")
    assert results["row_count"].detail == "4 rows (min None, max 3)"
    assert results["not_null"].detail == "nulls: {'org_name': 2}"
    assert results["unique"].detail == "1 repeated values"
    assert results["row_count_change"].detail == "2 → 4 rows (100.0%, max 10.0%)"
    assert "Example Arts Center" in results[f"sql: {sql}"].detail


def test_transform_must_create_output(tmp_path: Path) -> None:
    sql = tmp_path / "bad.sql"
    sql.write_text("create table something_else as select 1")
    with pytest.raises(ValueError, match="`output`"):
        built(tmp_path, entry=derived(transform=str(sql)))


# --- The whole build step -------------------------------------------------------------------


def load_input(store: FakeStore, root: Path, rows: list[dict[str, Any]] = ROWS) -> None:
    load_table(
        INPUT.slug,
        rows,
        change_signal=rows_hash(rows),
        store=store,
        con=connect(),
        root=str(root),
        run_id="run-1",
    )


def run_build(store: FakeStore, root: Path, entry: DerivedEntry | None = None) -> Build:
    return build(
        entry or derived(), store=store, con=connect(), root=str(root), repo=REPO, run_id="run-1"
    )


def test_build_archives_output_and_is_reused_while_nothing_changes(tmp_path: Path) -> None:
    store = FakeStore()
    load_input(store, tmp_path)
    first = run_build(store, tmp_path)
    assert (first.status, first.row_count, first.skipped) == ("built", 2, False)
    assert first.output_path == (
        f"{tmp_path}/builds/queens-arts-organizations/2026-11-18-{first.fingerprint[:12]}/output.parquet"
    )
    con = connect()
    con.execute("load spatial")
    assert con.execute(f"select count(geom) from '{first.output_path}'").fetchone() == (1,)

    again = run_build(store, tmp_path)
    assert again.skipped
    assert again == first
    assert len(store.builds) == 1


def test_changed_rows_or_config_rebuild(tmp_path: Path) -> None:
    store = FakeStore()
    load_input(store, tmp_path)
    first = run_build(store, tmp_path)

    columns = {**QUEENS_ARTS["columns"], "tagline": "Reworded."}
    reworded = run_build(store, tmp_path, derived(columns=columns))
    assert not reworded.skipped and reworded.fingerprint != first.fingerprint

    load_input(store, tmp_path, [*ROWS, airtable_row("recC", **{"Org Name": "New Org"})])
    grown = run_build(store, tmp_path)
    assert not grown.skipped and grown.row_count == 3
    assert grown.fingerprint not in {first.fingerprint, reworded.fingerprint}


def test_failed_build_is_recorded_and_retried(tmp_path: Path) -> None:
    store = FakeStore()
    load_input(store, tmp_path)
    strict = derived(checks=[{"row_count": {"min": 5}}])
    failed = run_build(store, tmp_path, strict)
    assert (failed.status, failed.output_path) == ("failed", None)
    assert [c.name for c in failed.failures] == ["row_count"]
    assert not list(tmp_path.rglob("output.parquet"))

    retried = run_build(store, tmp_path, strict)  # a failure is never reused
    assert not retried.skipped
    assert [b.status for b in store.builds] == ["failed", "failed"]


def test_row_count_change_compares_with_the_published_build(tmp_path: Path) -> None:
    store = FakeStore()
    load_input(store, tmp_path)
    store.builds.append(Build("queens-arts-organizations", "old", "published", {}, (), 100, "x"))
    result = run_build(store, tmp_path)
    assert result.status == "failed"
    assert [c.detail for c in result.failures] == ["100 → 2 rows (98.0%, max 50.0%)"]


def test_build_needs_its_inputs_loaded(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="has no table yet"):
        run_build(FakeStore(), tmp_path)


def test_build_works_when_no_row_has_coordinates(tmp_path: Path) -> None:
    """Empty-everywhere columns arrive as text; the transform must still make numbers."""
    con, _ = built(tmp_path, [airtable_row("recA", **{"Org Name": "No Location"})])
    assert con.execute(
        "select typeof(latitude), typeof(founded), geom is null from output"
    ).fetchone() == ("DOUBLE", "INTEGER", True)


def test_reused_build_is_rechecked_against_what_is_published_now(tmp_path: Path) -> None:
    store = FakeStore()
    load_input(store, tmp_path)
    first = run_build(store, tmp_path)  # 2 rows, nothing published: passes

    # A close row count published since: still reused, with the comparison updated.
    store.builds.append(Build("queens-arts-organizations", "other", "published", {}, (), 2, "x"))
    reused = run_build(store, tmp_path)
    assert reused.skipped
    assert {c.name: c.detail for c in reused.checks}["row_count_change"] == (
        "2 → 2 rows (0.0%, max 50.0%)"
    )

    # A very different row count published since: not reused, and the failure recorded.
    store.builds.append(Build("queens-arts-organizations", "other", "published", {}, (), 100, "x"))
    rebuilt = run_build(store, tmp_path)
    assert not rebuilt.skipped
    assert rebuilt.status == "failed"
    assert [c.name for c in rebuilt.failures] == ["row_count_change"]
    assert store.builds[-1] == rebuilt
    assert first.fingerprint == rebuilt.fingerprint


def test_transform_error_is_recorded_as_a_failed_build(tmp_path: Path) -> None:
    store = FakeStore()
    # Text where the transform expects a year: `founded::integer` can't cast it.
    load_input(store, tmp_path, [airtable_row("recA", **{"Org Name": "X", "Founded": "unknown"})])
    failed = run_build(store, tmp_path)
    assert (failed.status, failed.output_path, failed.row_count) == ("failed", None, None)
    [error] = failed.failures
    assert error.name == "build"
    assert error.detail.startswith("ConversionException:")
    assert store.builds == [failed]


def test_sql_check_error_is_recorded_as_a_failed_build(tmp_path: Path) -> None:
    store = FakeStore()
    load_input(store, tmp_path)
    broken = tmp_path / "broken.sql"
    broken.write_text("select no_such_column from output")
    failed = run_build(store, tmp_path, derived(checks=[{"sql": str(broken)}]))
    assert failed.status == "failed"
    assert failed.failures[0].detail.startswith("BinderException:")
    assert store.builds == [failed]
