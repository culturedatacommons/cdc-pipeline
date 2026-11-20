"""Publishes a derived build to the live portal, in test mode. Run deliberately:

HARVESTER_LIVE_TESTS=1 PORTALJS_CLOUD_API_KEY=... uv run pytest -m live tests/live

Builds from made-up rows into a temporary folder, publishes to one private
`cultureapolicy--zz-test-...` record, publishes a changed build over it, and soft-deletes
the record even if a step fails. Nothing touches the database or the bucket. The record's
uploaded files stay online at unguessable URLs after the delete (design §14.12).
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from fakes import FakeStore, transaction
from test_build import REPO, ROWS, airtable_row, load_input
from test_publish import SLUG, licensed_config

from harvester.data.build import build
from harvester.data.tables import connect
from harvester.publish import publish
from harvester.steps import Run
from harvester.targets.portaljs import PortalJS

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(
        not (os.environ.get("HARVESTER_LIVE_TESTS") and os.environ.get("PORTALJS_CLOUD_API_KEY")),
        reason="set HARVESTER_LIVE_TESTS=1 and PORTALJS_CLOUD_API_KEY to write to the portal",
    ),
]


@pytest.fixture
def portal() -> Iterator[PortalJS]:
    config, _ = licensed_config()
    with httpx.Client(timeout=60) as client:
        yield PortalJS.from_config(
            client, config.target, api_key=os.environ["PORTALJS_CLOUD_API_KEY"], test_mode=True
        )


def test_publish_then_republish_a_changed_build(portal: PortalJS, tmp_path: Path) -> None:
    stamp = datetime.now(UTC).strftime("%Y%m%d%H%M%S")
    # The default organization: Flushing Town Hall's, which datasets.yml names, doesn't
    # exist on the portal yet.
    config, entry = licensed_config(name=f"{portal.test_name_prefix}publish-{stamp}", org=None)
    store = FakeStore()

    def build_and_publish(rows: list[dict[str, Any]]) -> Any:
        load_input(store, tmp_path, rows)
        built = build(
            entry,
            store=store,
            con=connect(),
            root=str(tmp_path),
            repo=REPO,
            run_id="live",
        )
        run = Run(config, entry, "live", dry_run=False)
        return publish(
            run,
            built,
            portal=portal,
            open_store=lambda: transaction(store),
            con=connect(),
            transform=None,
        ), built

    first, _ = build_and_publish(ROWS)
    record_id = first.record_id
    assert record_id is not None
    try:
        live = portal.get(record_id)
        assert live is not None
        assert live["private"] is True
        assert live["license_id"] == "cc-by"
        first_resources = [(r["id"], r["url"]) for r in live["resources"]]
        assert len(first_resources) == 3
        with httpx.Client(timeout=60) as anonymous:
            csv = anonymous.get(live["resources"][0]["url"]).text
        assert csv.startswith("org_name,category") and "Example Arts Center" in csv

        portal.write(record_id, {"title": "Curated title"})  # a curator's edit
        second, built = build_and_publish([*ROWS, airtable_row("recC", **{"Org Name": "New Org"})])
        assert second.uploads == ("csv", "geojson", "dictionary")

        live = portal.get(record_id)
        assert live is not None
        assert live["title"] == "Curated title"
        assert [r["id"] for r in live["resources"]] == [rid for rid, _ in first_resources]
        assert all(
            r["url"] != url for r, (_, url) in zip(live["resources"], first_resources, strict=True)
        )
        assert {e["key"]: e["value"] for e in live["extras"]}["Build"] == built.fingerprint[:12]
        with httpx.Client(timeout=60) as anonymous:
            assert "New Org" in anonymous.get(live["resources"][0]["url"]).text
        assert store.current_publication(SLUG) is not None
    finally:
        portal.delete(record_id)
