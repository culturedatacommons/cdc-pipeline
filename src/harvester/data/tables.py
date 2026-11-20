"""Input tables: a source's rows, stored as Parquet for derived datasets (design §4.4).

Files live under `<root>/tables/<slug>/<date>-<hash>.parquet`. The root is
`s3://harvest-data` in production (Supabase Storage through its S3 endpoint) and a local
folder in tests; DuckDB writes either. `harvest.table_version` records which file is
current for each input, so a source whose change signal hasn't moved reuses its last
file instead of writing a new one.

No Dagster imports here: `harvester.defs` wraps `load_table` in an asset.
"""

from __future__ import annotations

import hashlib
import json
import re
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol

import duckdb


@dataclass(frozen=True)
class TableVersion:
    slug: str
    path: str
    content_hash: str
    change_signal: str
    row_count: int
    columns: tuple[str, ...]


class TableStore(Protocol):
    def latest_table_version(self, slug: str) -> TableVersion | None: ...
    def add_table_version(self, version: TableVersion, run_id: str) -> None: ...
    def now(self) -> datetime: ...


def rows_hash(rows: Sequence[Mapping[str, Any]]) -> str:
    """sha256 of the rows as canonical JSON. Unlike a hash of the Parquet file, it doesn't
    change when DuckDB's encoding does."""
    canonical = json.dumps(list(rows), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def snake_case(name: str) -> str:
    """'Does your venue accept booking requests?' -> 'does_your_venue_accept_booking_requests'"""
    return re.sub(r"[^0-9a-z]+", "_", name.lower()).strip("_")


def connect(
    *,
    endpoint: str | None = None,
    region: str | None = None,
    key_id: str | None = None,
    secret: str | None = None,
) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection, able to read and write `s3://` when S3 credentials are given.

    `endpoint` is the host and path without a scheme, such as
    `<project>.storage.supabase.co/storage/v1/s3`. Supabase needs path-style URLs.
    """
    con = duckdb.connect()
    if key_id and secret and endpoint:
        values = {
            "KEY_ID": key_id,
            "SECRET": secret,
            "ENDPOINT": endpoint,
            "REGION": region or "us-east-1",
            "URL_STYLE": "path",
        }
        options = ", ".join(f"{k} {sql_literal(v)}" for k, v in values.items())
        con.execute(f"create secret harvest_data (type s3, {options})")
    return con


def load_table(
    slug: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    change_signal: str,
    store: TableStore,
    con: duckdb.DuckDBPyConnection,
    root: str,
    run_id: str,
) -> tuple[TableVersion, bool]:
    """Store `rows` as the input's current table, unless nothing changed.

    Returns the current version and whether a new file was written. Column names become
    snake_case (design §17.2).
    """
    latest = store.latest_table_version(slug)
    if latest is not None and latest.change_signal == change_signal:
        return latest, False
    if not rows:
        # Zero rows is far more likely a broken filter or an emptied view than real data.
        raise ValueError(f"{slug}: the source returned no rows")

    renamed = _snake_rows(rows)
    content_hash = rows_hash(renamed)
    if latest is not None and latest.content_hash == content_hash:
        return latest, False  # a new signal, but the same rows: keep the file
    path = f"{root.rstrip('/')}/tables/{slug}/{store.now():%Y-%m-%d}-{content_hash[:12]}.parquet"
    columns = write_parquet(con, renamed, path)
    version = TableVersion(slug, path, content_hash, change_signal, len(renamed), columns)
    store.add_table_version(version, run_id)
    return version, True


def write_parquet(
    con: duckdb.DuckDBPyConnection, rows: Sequence[Mapping[str, Any]], path: str
) -> tuple[str, ...]:
    """Write rows to Parquet with DuckDB's type inference over every row. Returns the
    column names. A column that's null in every row is written as VARCHAR, not NULL."""
    make_parent(path)
    with tempfile.TemporaryDirectory() as scratch:
        ndjson = Path(scratch) / "rows.ndjson"
        ndjson.write_text("\n".join(json.dumps(row, ensure_ascii=False) for row in rows))
        relation = con.read_json(str(ndjson), format="newline_delimited", sample_size=-1)
        select = ", ".join(
            f'"{name}"::varchar as "{name}"' if str(kind) == '"NULL"' else f'"{name}"'
            for name, kind in zip(relation.columns, relation.types, strict=True)
        )
        con.execute(
            f"copy (select {select} from read_json({sql_literal(str(ndjson))},"
            f" format = 'newline_delimited', sample_size = -1))"
            f" to {sql_literal(path)} (format parquet)"
        )
        return tuple(relation.columns)


def _snake_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    names = list(rows[0])
    snake = [snake_case(name) for name in names]
    if len(set(snake)) != len(snake) or "" in snake:
        raise ValueError(f"column names collide or vanish in snake_case: {names}")
    return [{new: row.get(old) for old, new in zip(names, snake, strict=True)} for row in rows]


def make_parent(path: str) -> None:
    """Create a local file's folder. Object storage (`s3://`) has no folders to make."""
    if "://" not in path:
        Path(path).parent.mkdir(parents=True, exist_ok=True)


def sql_literal(value: str) -> str:
    """A quoted SQL string literal, for the places DuckDB takes no parameters."""
    return "'" + value.replace("'", "''") + "'"
