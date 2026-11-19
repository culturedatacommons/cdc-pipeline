"""Writes to the live portal, in test mode. Run deliberately:

    HARVESTER_LIVE_TESTS=1 PORTALJS_CLOUD_API_KEY=... uv run pytest -m live

Creates one private `cultureapolicy--zz-test-...` record, exercises the write path the
pipeline depends on, and soft-deletes the record even if a step fails. Uses only tags that
already exist in the portal's vocabulary, so it adds nothing to CAPI's tag list. The write
mode comes from datasets.yml, so switching it there tests the fallback too.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from harvester.config import load_config
from harvester.merge.normalize import normalize
from harvester.merge.plan import build_plan
from harvester.sources.socrata import resource_key
from harvester.targets.portaljs import (
    LAST_UPDATED_EXTRA,
    PortalJS,
    ProtectedRecordError,
    build_payload,
)

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(
        not (os.environ.get("HARVESTER_LIVE_TESTS") and os.environ.get("PORTALJS_CLOUD_API_KEY")),
        reason="set HARVESTER_LIVE_TESTS=1 and PORTALJS_CLOUD_API_KEY to write to the portal",
    ),
]

CONFIG = load_config(Path(__file__).resolve().parents[2] / "datasets.yml")
CURATED_RECORD_ID = "b7026433-3c1d-4e60-9e22-91c52d04d836"  # parks-permit-areas
FIELDS = CONFIG.governed_fields()
RESOURCE_FIELDS = CONFIG.defaults.resources.fields


def norm(package: dict[str, Any]) -> Any:
    return normalize(
        package,
        fields=FIELDS,
        resource_fields=RESOURCE_FIELDS,
        resource_key=resource_key,
        volatile_extras=frozenset({LAST_UPDATED_EXTRA}),
    )


@pytest.fixture
def portal() -> Iterator[PortalJS]:
    with httpx.Client(timeout=60) as client:
        yield PortalJS.from_config(
            client, CONFIG.target, api_key=os.environ["PORTALJS_CLOUD_API_KEY"], test_mode=True
        )


@pytest.fixture
def record(portal: PortalJS) -> Iterator[dict[str, Any]]:
    stamp = datetime.now(UTC).strftime("%Y%m%d%H%M%S")
    upstream = {
        "name": f"{portal.test_name_prefix}{stamp}",
        "title": "Pipeline write test",
        "notes": "Created by the cdc-pipeline live tests. Safe to delete.",
        "tags": [{"name": "parks"}],
        "resources": [{"url": "https://example.org/data/a.csv", "name": "A"}],
        "extras": [{"key": "Source URL", "value": "https://example.org/d/test"}],
    }
    created = portal.create(upstream).result
    assert created is not None
    try:
        yield {"id": created["id"], "upstream": upstream}
    finally:
        portal.delete(created["id"])


def test_write_path(portal: PortalJS, record: dict[str, Any]) -> None:
    record_id = record["id"]
    live = portal.get(record_id)
    assert live is not None
    assert live["private"] is True
    resource_id = live["resources"][0]["id"]

    # A scalar patch leaves every other field alone.
    portal.write(record_id, {"title": "Patched title"})
    after = portal.get(record_id)
    assert after is not None
    assert after["title"] == "Patched title"
    assert after["notes"] == live["notes"]
    assert [t["name"] for t in after["tags"]] == ["parks"]
    assert [r["id"] for r in after["resources"]] == [resource_id]
    assert norm(after).extras == norm(live).extras

    # A list patch sends the whole list, and every entry survives.
    portal.write(record_id, {"tags": [{"name": "parks"}, {"name": "monuments"}]})
    after = portal.get(record_id)
    assert after is not None
    assert sorted(t["name"] for t in after["tags"]) == ["monuments", "parks"]

    # The full planner path: upstream changes notes and adds a resource.
    base = norm(record["upstream"])
    ours = norm(after)
    theirs_package = {
        **record["upstream"],
        "notes": "Upstream revised these notes.",
        "resources": [
            *record["upstream"]["resources"],
            {"url": "https://example.org/data/b.csv", "name": "B"},
        ],
    }
    plan = build_plan(base=base, ours=ours, theirs=norm(theirs_package))
    assert set(plan.changes) == {"notes", "resources"}
    payload = build_payload(plan, ours_raw=after, resource_key=resource_key, updated_at="2026")
    portal.write(record_id, payload)

    final = portal.get(record_id)
    assert final is not None
    assert final["notes"] == "Upstream revised these notes."
    assert final["title"] == "Patched title"  # the earlier "curator" edit survived
    assert [r["url"] for r in final["resources"]] == [
        "https://example.org/data/a.csv",
        "https://example.org/data/b.csv",
    ]
    assert final["resources"][0]["id"] == resource_id  # updated in place, not recreated
    extras = {e["key"]: e["value"] for e in final["extras"]}
    assert extras[LAST_UPDATED_EXTRA] == "2026"
    assert extras["Source URL"] == "https://example.org/d/test"


def test_test_mode_refuses_a_curated_record(portal: PortalJS) -> None:
    """Only reads: the guard looks the record up and refuses before any write."""
    with pytest.raises(ProtectedRecordError):
        portal.write(CURATED_RECORD_ID, {"title": "must never be sent"})


def test_record_can_be_added_to_a_collection(portal: PortalJS, record: dict[str, Any]) -> None:
    """CKAN only lets a key add a record to a collection its user may edit. The test record
    is private, so it never shows publicly in the collection, and is deleted afterwards."""
    [collection] = sorted(CONFIG.defaults.collections)
    portal.write(record["id"], {"groups": [{"name": collection}]})
    after = portal.get(record["id"])
    assert after is not None
    assert [g["name"] for g in after["groups"]] == [collection]


def test_upload_and_replace(portal: PortalJS, record: dict[str, Any]) -> None:
    """The upload path the derived datasets depend on (design §14.12)."""
    first = portal.upload(
        record["id"], b"a,b\n1,2\n", filename="probe.csv", name="Probe", format="CSV"
    )
    assert first.result is not None
    resource_id, url1 = first.result["id"], first.result["url"]
    with httpx.Client(timeout=60) as anonymous:  # files are public, even on a private record
        assert anonymous.get(url1).content == b"a,b\n1,2\n"

        again = portal.upload(
            record["id"],
            b"a,b\n3,4\n",
            filename="probe.csv",
            name="Probe",
            format="CSV",
            resource_id=resource_id,
        )
        assert again.result is not None
        url2 = again.result["url"]
        assert again.result["id"] == resource_id  # replaced in place...
        assert url2 != url1  # ...but every upload gets a new URL
        assert anonymous.get(url2).content == b"a,b\n3,4\n"
        assert anonymous.get(url1).status_code == 200  # and old files stay up

    live = portal.get(record["id"])
    assert live is not None
    assert [(r["id"], r["url"]) for r in live["resources"] if r["id"] == resource_id] == [
        (resource_id, url2)
    ]
