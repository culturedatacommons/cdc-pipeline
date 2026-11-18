"""Apply the SQL files in `sql/`, in order, each at most once.

Run with the admin URL, never the pipeline's:

    uv run python -m harvester.store.migrate            # show pending migrations
    uv run python -m harvester.store.migrate --apply    # apply them

Each file runs in its own transaction, so a failing file changes nothing. Applied files
are recorded with a checksum, and the runner refuses to continue if an applied file has
since been edited: the database would no longer match the repo. Fix it with a new
migration instead.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import LiteralString, cast

import psycopg

SQL_DIR = Path(__file__).resolve().parents[3] / "sql"

BOOKKEEPING = """
create schema if not exists harvest;
create table if not exists harvest.schema_migrations (
  version     text primary key,
  checksum    text not null,
  applied_at  timestamptz not null default now()
);
"""


@dataclass(frozen=True)
class Migration:
    version: str  # the file name without .sql, e.g. "0001_roles_and_schemas"
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.encode()).hexdigest()


class MigrationError(Exception):
    pass


def load(directory: Path = SQL_DIR) -> list[Migration]:
    return [Migration(p.stem, p.read_text()) for p in sorted(directory.glob("*.sql"))]


def pending(migrations: Sequence[Migration], applied: Mapping[str, str]) -> list[Migration]:
    """The migrations not yet applied. `applied` maps version to recorded checksum."""
    known = {m.version for m in migrations}
    problems = [f"{v} is recorded as applied but not in sql/" for v in applied if v not in known]
    problems += [
        f"{m.version} was edited after it was applied"
        for m in migrations
        if m.version in applied and applied[m.version] != m.checksum
    ]
    if problems:
        raise MigrationError("; ".join(problems))
    return [m for m in migrations if m.version not in applied]


def run(url: str, *, apply: bool, directory: Path = SQL_DIR) -> list[str]:
    migrations = load(directory)
    with psycopg.connect(url, connect_timeout=15) as conn:
        # Listing pending migrations writes nothing; the bookkeeping table is only
        # created when applying.
        if apply:
            with conn.transaction():
                conn.execute(BOOKKEEPING)
        exists = conn.execute("select to_regclass('harvest.schema_migrations')").fetchone()
        rows = (
            conn.execute("select version, checksum from harvest.schema_migrations").fetchall()
            if exists and exists[0]
            else []
        )
        todo = pending(migrations, dict(rows))
        if apply:
            for migration in todo:
                with conn.transaction():
                    # The file's contents are the statement; it's trusted repo code.
                    conn.execute(cast(LiteralString, migration.sql))
                    conn.execute(
                        "insert into harvest.schema_migrations (version, checksum) values (%s, %s)",
                        (migration.version, migration.checksum),
                    )
    return [m.version for m in todo]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Apply the SQL migrations in sql/.")
    parser.add_argument("--apply", action="store_true", help="apply pending migrations")
    args = parser.parse_args(argv)
    url = os.environ.get("DATABASE_ADMIN_URL")
    if not url:
        print("DATABASE_ADMIN_URL is not set", file=sys.stderr)
        return 2
    versions = run(url, apply=args.apply)
    verb = "applied" if args.apply else "pending"
    print(f"{verb}: {', '.join(versions) if versions else 'none'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
