from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from merge_helpers import rec, res

from harvester.merge.normalize import normalize
from harvester.merge.plan import build_plan
from harvester.sources.socrata import resource_key
from harvester.targets.portaljs import (
    LAST_UPDATED_EXTRA,
    UPLOAD_HOST,
    PortalError,
    PortalJS,
    ProtectedRecordError,
    build_payload,
)

BASE = "https://portal.example/api/3/action"
TEST_RECORD = {"id": "t1", "name": "org--zz-test-a", "state": "active", "title": "Old"}
REAL_RECORD = {"id": "r1", "name": "org--curated", "state": "active", "title": "Curated"}
RECORDS = {r["id"]: r for r in (TEST_RECORD, REAL_RECORD)}

Handler = Callable[[httpx.Request], httpx.Response]


class FakeCkan:
    """Answers package_show from RECORDS and records every write it receives."""

    def __init__(self, write_response: httpx.Response | None = None) -> None:
        self.writes: list[tuple[str, dict[str, Any]]] = []
        self.requests: list[httpx.Request] = []
        self.write_response = write_response

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        action = request.url.path.rsplit("/", 1)[-1]
        if action == "package_show":
            record = RECORDS.get(request.url.params["id"])
            if record is None:
                return httpx.Response(
                    404, json={"success": False, "error": {"message": "Not found"}}
                )
            return httpx.Response(200, json={"success": True, "result": record})
        self.writes.append((action, json.loads(request.content)))
        return self.write_response or httpx.Response(
            200, json={"success": True, "result": {"ok": 1}}
        )


def portal(fake: FakeCkan, **options: Any) -> PortalJS:
    client = httpx.Client(transport=httpx.MockTransport(fake))
    return PortalJS(client, url="https://portal.example", org="org", api_key="key", **options)


def test_get_sends_the_key_and_handles_missing_records() -> None:
    fake = FakeCkan()
    target = portal(fake)
    assert target.get("r1") == REAL_RECORD
    assert target.get("nope") is None
    assert fake.requests[0].headers["Authorization"] == "key"


def test_patch_mode_sends_only_the_payload() -> None:
    fake = FakeCkan()
    portal(fake).write("r1", {"title": "New"})
    assert fake.writes == [("package_patch", {"title": "New", "id": "r1"})]


def test_update_mode_applies_the_payload_to_the_live_record() -> None:
    fake = FakeCkan()
    portal(fake, write_mode="update").write("r1", {"title": "New"})
    assert fake.writes == [("package_update", {**REAL_RECORD, "title": "New"})]


def test_dry_run_sends_nothing() -> None:
    fake = FakeCkan()
    write = portal(fake, dry_run=True).write("r1", {"title": "New"})
    assert fake.writes == []
    assert write.result is None
    assert write.payload == {"title": "New", "id": "r1"}


def test_ckan_errors_are_raised_with_the_action() -> None:
    error = httpx.Response(
        400, json={"success": False, "error": {"message": "Action name not known"}}
    )
    with pytest.raises(PortalError, match="package_patch failed") as raised:
        portal(FakeCkan(write_response=error)).write("r1", {"title": "New"})
    assert raised.value.status == 400


# --- Uploads -----------------------------------------------------------------------------


class FakeUploads(FakeCkan):
    """Answers the upload actions the way PortalJS Cloud does, and accepts the PUT."""

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "PUT":
            self.requests.append(request)
            return httpx.Response(200)
        action = request.url.path.rsplit("/", 1)[-1]
        if action in ("resource_create", "resource_upload"):
            body = json.loads(request.content)
            self.writes.append((action, body))
            rid = body.get("id") or "new-res"
            result = {
                "id": rid,
                "presigned_url": f"https://r2.example/put/{rid}?X-Amz-Signature=s",
                "object_key": f"resources/{rid}/data-abc123.csv",
            }
            if action == "resource_upload":
                del result["id"]  # resource_upload doesn't echo the id
            return httpx.Response(200, json={"success": True, "result": result})
        return super().__call__(request)


def test_upload_creates_a_resource_puts_the_file_and_sets_its_url() -> None:
    fake = FakeUploads()
    write = portal(fake).upload("r1", b"a,b\n", filename="data.csv", name="Data", format="CSV")
    assert fake.writes == [
        (
            "resource_create",
            {"package_id": "r1", "name": "Data", "format": "CSV", "filename": "data.csv"},
        ),
        (
            "resource_patch",
            {"id": "new-res", "url": UPLOAD_HOST + "resources/new-res/data-abc123.csv"},
        ),
    ]
    [put] = [r for r in fake.requests if r.method == "PUT"]
    assert put.content == b"a,b\n"
    assert put.headers["Content-Type"] == "text/csv"
    assert "Authorization" not in put.headers  # the API key never goes to storage
    assert write.action == "resource_patch"


def test_upload_replaces_an_existing_resource_in_place() -> None:
    fake = FakeUploads()
    portal(fake).upload(
        "r1", b"x", filename="data.csv", name="Data", format="CSV", resource_id="res9"
    )
    assert fake.writes == [
        ("resource_upload", {"id": "res9", "filename": "data.csv"}),
        ("resource_patch", {"id": "res9", "url": UPLOAD_HOST + "resources/res9/data-abc123.csv"}),
    ]


def test_upload_dry_run_sends_nothing() -> None:
    fake = FakeUploads()
    write = portal(fake, dry_run=True).upload(
        "r1", b"x", filename="data.csv", name="Data", format="CSV"
    )
    assert fake.writes == []
    assert not [r for r in fake.requests if r.method == "PUT"]
    assert write.result is None


def test_failed_put_is_raised_and_leaves_the_url_alone() -> None:
    class FailingPut(FakeUploads):
        def __call__(self, request: httpx.Request) -> httpx.Response:
            if request.method == "PUT":
                return httpx.Response(403, text="SignatureDoesNotMatch")
            return super().__call__(request)

    fake = FailingPut()
    with pytest.raises(PortalError, match="upload PUT"):
        portal(fake).upload("r1", b"x", filename="data.csv", name="Data", format="CSV")
    assert [action for action, _ in fake.writes] == ["resource_create"]


# --- Test mode ---------------------------------------------------------------------------


def test_test_mode_creates_only_private_prefixed_records() -> None:
    fake = FakeCkan()
    target = portal(fake, test_mode=True)
    with pytest.raises(ProtectedRecordError):
        target.create({"name": "org--anything"})
    target.create({"name": "org--zz-test-new", "private": False})
    assert fake.writes == [
        ("package_create", {"name": "org--zz-test-new", "private": True, "owner_org": "org"})
    ]


def test_create_uses_the_target_org_unless_the_package_names_one() -> None:
    fake = FakeCkan()
    target = portal(fake)
    target.create({"name": "org--a"})
    target.create({"name": "org--b", "owner_org": "org--partner"})
    assert [body["owner_org"] for _, body in fake.writes] == ["org", "org--partner"]


@pytest.mark.parametrize("operation", ["write", "delete"])
def test_test_mode_refuses_real_records(operation: str) -> None:
    fake = FakeCkan()
    target = portal(fake, test_mode=True)
    with pytest.raises(ProtectedRecordError, match="org--curated"):
        if operation == "write":
            target.write("r1", {"title": "x"})
        else:
            target.delete("r1")
    assert fake.writes == []


def test_test_mode_allows_prefixed_records() -> None:
    fake = FakeCkan()
    target = portal(fake, test_mode=True)
    target.write("t1", {"title": "New"})
    target.delete("t1")
    assert [action for action, _ in fake.writes] == ["package_patch", "package_delete"]


@pytest.mark.parametrize("write_mode", ["patch", "update"])
def test_test_mode_writes_keep_records_private(write_mode: str) -> None:
    fake = FakeCkan()
    portal(fake, test_mode=True, write_mode=write_mode).write("t1", {"private": False})
    [(_, sent)] = fake.writes
    assert sent["private"] is True


def test_update_mode_in_test_mode_reads_the_record_once() -> None:
    fake = FakeCkan()
    portal(fake, test_mode=True, write_mode="update").write("t1", {"title": "New"})
    shows = [r for r in fake.requests if r.url.path.endswith("/package_show")]
    assert len(shows) == 1
    assert fake.writes == [("package_update", {**TEST_RECORD, "title": "New", "private": True})]


# --- Payloads ----------------------------------------------------------------------------

FIELDS = ("title", "notes", "tags")
RESOURCE_FIELDS = ("name", "description", "format")


def test_payload_clears_with_empty_string_and_writes_tag_names() -> None:
    base = rec({"title": "T", "notes": "N", "tags": ("a",)})
    ours = rec({"title": "T", "notes": "N", "tags": ("a",)})
    theirs = rec({"title": "T", "notes": None, "tags": ("a", "b")})
    plan = build_plan(base=base, ours=ours, theirs=theirs)
    payload = build_payload(plan, ours_raw={}, resource_key=resource_key, updated_at="now")
    assert payload["notes"] == ""
    assert payload["tags"] == [{"name": "a"}, {"name": "b"}]
    assert "title" not in payload


OLD_URL = "https://d.org/api/views/x/files/a1?filename=Old.xlsx"


def test_payload_keeps_resource_ids_and_ungoverned_fields() -> None:
    live = {
        "title": "T",
        "resources": [
            {
                "id": "res-1",
                "url": OLD_URL,
                "name": "Dictionary",
                "description": "Curated",
                "format": "XLSX",
            },
            {
                "id": "res-2",
                "url": "https://blob.example/upload.geojson",
                "url_type": "upload",
                "name": "Curator upload",
            },
        ],
        "extras": [{"key": "Source URL", "value": "s"}, {"key": "Last Harvested At", "value": "t"}],
    }

    def norm(package: dict[str, Any]) -> Any:
        return normalize(
            package, fields=FIELDS, resource_fields=RESOURCE_FIELDS, resource_key=resource_key
        )

    ours = norm(live)
    # The snapshot holds what upstream sent last time: no description, no upload.
    base = norm(
        {
            "title": "T",
            "resources": [{"url": OLD_URL, "name": "Dictionary"}],
            "extras": [{"key": "Source URL", "value": "s"}],
        }
    )
    theirs_package = {
        "title": "T",
        "resources": [
            {"url": "https://d.org/api/views/x/files/a1?filename=New.xlsx", "name": "Dictionary"},
            {"url": "https://d.org/api/views/x/rows.csv", "name": "Data"},
        ],
        "extras": [{"key": "Source URL", "value": "s"}],
    }
    theirs = norm(theirs_package)
    plan = build_plan(
        base=base, ours=ours, theirs=theirs, retired_extras=frozenset({"Last Harvested At"})
    )
    payload = build_payload(plan, ours_raw=live, resource_key=resource_key, updated_at="now")

    first, upload, new = payload["resources"]
    assert first["id"] == "res-1"
    assert first["url"].endswith("filename=New.xlsx")  # URL follows upstream
    assert (first["description"], first["format"]) == ("Curated", "XLSX")  # curated values kept
    assert upload == live["resources"][1]  # untouched, including url_type
    assert "id" not in new
    assert payload["extras"] == [
        {"key": "Source URL", "value": "s"},
        {"key": LAST_UPDATED_EXTRA, "value": "now"},
    ]


def test_title_only_change_still_sends_whole_extras_with_timestamp() -> None:
    base = rec({"title": "A"}, extras={"Source URL": "s"})
    ours = rec({"title": "A"}, extras={"Source URL": "s", "Curator note": "n"})
    theirs = rec({"title": "B"}, extras={"Source URL": "s"})
    plan = build_plan(base=base, ours=ours, theirs=theirs)
    payload = build_payload(plan, ours_raw={}, resource_key=resource_key, updated_at="now")
    assert set(payload) == {"title", "extras"}
    assert {e["key"] for e in payload["extras"]} == {
        "Source URL",
        "Curator note",
        LAST_UPDATED_EXTRA,
    }


def test_empty_plan_has_no_payload() -> None:
    same = rec({"title": "A"}, {"k": res("u")})
    plan = build_plan(base=same, ours=same, theirs=same)
    with pytest.raises(ValueError, match="nothing to write"):
        build_payload(plan, ours_raw={}, resource_key=resource_key, updated_at="now")


def test_test_mode_upload_refuses_real_records_and_foreign_resources() -> None:
    fake = FakeUploads()
    target = portal(fake, test_mode=True)
    with pytest.raises(ProtectedRecordError, match="org--curated"):
        target.upload("r1", b"x", filename="d.csv", name="D", format="CSV")
    with pytest.raises(ProtectedRecordError, match="isn't on"):
        target.upload("t1", b"x", filename="d.csv", name="D", format="CSV", resource_id="other")
    assert fake.writes == []
