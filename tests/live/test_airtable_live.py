"""Reads the real Queens Arts Airtable table. Read only. Run deliberately:

HARVESTER_LIVE_TESTS=1 AIRTABLE_TOKEN=... uv run pytest -m live tests/live/test_airtable_live.py
"""

from __future__ import annotations

import os
from pathlib import Path

import httpx
import pytest

from harvester.config import AirtableSource, InputEntry, load_config
from harvester.sources.airtable import ID_COLUMN, fetch_rows

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(
        not (os.environ.get("HARVESTER_LIVE_TESTS") and os.environ.get("AIRTABLE_TOKEN")),
        reason="set HARVESTER_LIVE_TESTS=1 and AIRTABLE_TOKEN to read Airtable",
    ),
]

CONFIG = load_config(Path(__file__).resolve().parents[2] / "datasets.yml")


def test_reads_only_the_listed_fields_of_approved_records() -> None:
    entry = CONFIG.entry("queens-arts-organizations-airtable")
    assert isinstance(entry, InputEntry)
    assert isinstance(entry.source, AirtableSource)
    with httpx.Client(timeout=60) as client:
        rows = fetch_rows(client, entry.source, token=os.environ["AIRTABLE_TOKEN"])
    assert rows
    assert all(set(row) == {ID_COLUMN, *entry.source.fields} for row in rows)
    assert len({row[ID_COLUMN] for row in rows}) == len(rows)
