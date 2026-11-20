from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import pytest
from fakes import FakeStore

from harvester.data.tables import connect, load_table, rows_hash, snake_case

ROWS: list[dict[str, Any]] = [
    {"airtable_id": "rec1", "Org Name": "A", "Founded": 1979, "Latitude": 40.7, "Unit": None},
    {"airtable_id": "rec2", "Org Name": "B", "Founded": None, "Latitude": None, "Unit": None},
]


def load(rows: list[dict[str, Any]], store: FakeStore, root: Path, signal: str | None = None):  # type: ignore[no-untyped-def]
    return load_table(
        "zz-input",
        rows,
        change_signal=signal or rows_hash(rows),
        store=store,
        con=connect(),
        root=str(root),
        run_id="run-1",
    )


def test_first_load_writes_typed_snake_case_parquet(tmp_path: Path) -> None:
    store = FakeStore()
    version, written = load(ROWS, store, tmp_path)
    assert written
    assert (
        version.path == f"{tmp_path}/tables/zz-input/2026-11-18-{version.content_hash[:12]}.parquet"
    )
    assert version.columns == ("airtable_id", "org_name", "founded", "latitude", "unit")
    assert version.row_count == 2
    assert store.tables == [version]

    described = duckdb.execute(f"describe select * from '{version.path}'").fetchall()
    types = {row[0]: row[1] for row in described}
    assert types == {
        "airtable_id": "VARCHAR",
        "org_name": "VARCHAR",
        "founded": "BIGINT",
        "latitude": "DOUBLE",
        "unit": "VARCHAR",  # null in every row, written as text rather than NULL
    }
    assert duckdb.execute(
        f"select org_name, founded from '{version.path}' order by 1"
    ).fetchall() == [
        ("A", 1979),
        ("B", None),
    ]


def test_unchanged_signal_reuses_the_file_without_writing(tmp_path: Path) -> None:
    store = FakeStore()
    first, _ = load(ROWS, store, tmp_path)
    again, written = load(ROWS, store, tmp_path)
    assert (again, written) == (first, False)
    assert len(store.tables) == 1
    assert len(list(tmp_path.rglob("*.parquet"))) == 1


def test_new_signal_with_identical_rows_keeps_the_file(tmp_path: Path) -> None:
    store = FakeStore()
    first, _ = load(ROWS, store, tmp_path, signal="2026-11-01")
    again, written = load(ROWS, store, tmp_path, signal="2026-11-02")
    assert (again, written) == (first, False)


def test_changed_rows_write_a_new_version(tmp_path: Path) -> None:
    store = FakeStore()
    first, _ = load(ROWS, store, tmp_path)
    edited = [dict(ROWS[0], **{"Org Name": "A2"}), ROWS[1]]
    second, written = load(edited, store, tmp_path)
    assert written
    assert second.path != first.path
    assert store.latest_table_version("zz-input") == second
    assert Path(first.path).exists()  # old files stay until the monthly cleanup


def test_no_rows_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="no rows"):
        load([], FakeStore(), tmp_path)


def test_colliding_column_names_are_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="collide"):
        load([{"Zip Code": "1", "zip-code": "2"}], FakeStore(), tmp_path)


@pytest.mark.parametrize(
    ("name", "snake"),
    [
        ("Org Name", "org_name"),
        ("Does your venue accept booking requests?", "does_your_venue_accept_booking_requests"),
        ("LinkedIn", "linkedin"),
        ("airtable_id", "airtable_id"),
    ],
)
def test_snake_case(name: str, snake: str) -> None:
    assert snake_case(name) == snake
