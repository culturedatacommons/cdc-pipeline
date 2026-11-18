from __future__ import annotations

from pathlib import Path

import pytest

from harvester.store.migrate import SQL_DIR, Migration, MigrationError, load, pending


def test_repo_migrations_load_in_order() -> None:
    versions = [m.version for m in load(SQL_DIR)]
    assert versions == sorted(versions)
    assert versions[:2] == ["0001_roles_and_schemas", "0002_harvest_tables"]


def test_pending_skips_applied() -> None:
    a, b = Migration("0001_a", "select 1;"), Migration("0002_b", "select 2;")
    assert pending([a, b], {"0001_a": a.checksum}) == [b]


def test_edited_migration_is_refused() -> None:
    a = Migration("0001_a", "select 1;")
    with pytest.raises(MigrationError, match="edited after it was applied"):
        pending([a], {"0001_a": "an-old-checksum"})


def test_migration_missing_from_repo_is_refused() -> None:
    with pytest.raises(MigrationError, match="not in sql/"):
        pending([], {"0001_gone": "x"})


def test_load_ignores_non_sql_files(tmp_path: Path) -> None:
    (tmp_path / "0001_a.sql").write_text("select 1;")
    (tmp_path / "notes.md").write_text("not a migration")
    assert [m.version for m in load(tmp_path)] == ["0001_a"]
