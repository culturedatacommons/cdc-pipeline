"""Copying a mirror's files to the portal, then syncing again, against a fake portal that
keeps state like CKAN does and a fake Socrata that serves the view, its CSV export, and its
attachment."""

from __future__ import annotations

import copy
from typing import Any

import httpx
import pytest
from fakes import FakePortal, FakeStore
from test_steps import CONFIG, ENTRY, RECORD, RECORD_ID, VIEW

from harvester.mirror_files import CopyAction, FileCopy, copy_files
from harvester.steps import Run, fetch_upstream, plan_sync, read_portal, sync
from harvester.targets.portaljs import UPLOAD_HOST, PortalJS

ROWS = "c44376df-3929-4645-b7e2-801e7618b1cd"  # the record's link to rows.csv
DICTIONARY = "04aaca9a-1173-4382-9659-d4ba80be0943"  # its link to the data dictionary
CURATED_NAME = "DCLA programs funding (all years)"


class World:
    def __init__(self) -> None:
        self.portal_server = FakePortal()
        record = copy.deepcopy(RECORD)
        self.resource(ROWS, record)["name"] = CURATED_NAME
        self.portal_server.records[RECORD_ID] = record
        self.view: dict[str, Any] = copy.deepcopy(VIEW)
        self.csv = b"program,amount\nA,1\n"
        self.files: dict[str, bytes] = {"5768529e-527a-4a55-a5fa-31b6e6b60499": b"xls bytes"}
        self.store = FakeStore()
        self.http = httpx.Client(transport=httpx.MockTransport(self._route))
        self.portal = PortalJS.from_config(self.http, CONFIG.target, api_key="k")

    def _route(self, request: httpx.Request) -> httpx.Response:
        if request.url.host != "data.cityofnewyork.us":
            return self.portal_server(request)
        path = request.url.path
        if path.endswith("/rows.csv"):
            return httpx.Response(410)  # the retired export, never downloaded
        if path == "/api/v3/views/y6fv-k6p7/query.csv" and request.method == "POST":
            return httpx.Response(200, content=self.csv)
        if "/files/" in path or "/api/assets/" in path:
            content = self.files.get(path.rsplit("/", 1)[-1])
            return httpx.Response(200, content=content) if content else httpx.Response(404)
        return httpx.Response(200, json=self.view)

    def sync(self, *, allow_cold_start: bool = False) -> Any:
        run = Run(CONFIG, ENTRY, "r", dry_run=False, allow_cold_start=allow_cold_start)
        upstream = fetch_upstream(run, http=self.http, store=self.store, app_token=None)
        state = read_portal(run, portal=self.portal, store=self.store)
        plan = plan_sync(run, upstream, state, store=self.store)
        return sync(run, upstream, state, plan, portal=self.portal, store=self.store)

    def copy(self, *, dry_run: bool = False) -> dict[str, FileCopy]:
        run = Run(CONFIG, ENTRY, "r", dry_run=dry_run)
        upstream = fetch_upstream(run, http=self.http, store=self.store, app_token=None)
        results = copy_files(
            run, upstream, http=self.http, portal=self.portal, store=self.store, app_token=None
        )
        return {"rows" if c.key.endswith("/rows.csv") else "dictionary": c for c in results}

    def resource(self, rid: str, record: dict[str, Any] | None = None) -> dict[str, Any]:
        record = record or self.portal_server.records[RECORD_ID]
        return next(r for r in record["resources"] if r["id"] == rid)

    def urls(self) -> list[str]:
        return [r["url"] for r in self.portal_server.records[RECORD_ID]["resources"]]


@pytest.fixture
def world() -> World:
    w = World()
    w.sync(allow_cold_start=True)  # bind and take the first snapshot
    w.sync()  # the first normal run drops the old harvester's timestamp, once
    return w


def test_every_file_is_copied_in_place_and_later_syncs_keep_the_copies(world: World) -> None:
    results = world.copy()
    assert {k: r.action for k, r in results.items()} == {
        "rows": CopyAction.UPLOADED,
        "dictionary": CopyAction.UPLOADED,
    }
    assert all(url.startswith(UPLOAD_HOST) for url in world.urls())
    assert world.resource(ROWS)["name"] == CURATED_NAME
    uploaded = world.portal_server.files
    assert uploaded[world.resource(ROWS)["url"].removeprefix(UPLOAD_HOST)] == world.csv
    assert world.resource(DICTIONARY)["url"].endswith(".xls")

    world.portal_server.actions.clear()
    assert world.sync().payload is None  # theirs points at the copies, and nothing differs
    assert world.portal_server.actions == []


def test_only_changed_files_are_uploaded_again(world: World) -> None:
    first = world.copy()
    world.csv += b"B,2\n"
    second = world.copy()
    assert second["rows"].action is CopyAction.UPLOADED
    assert second["rows"].detail != first["rows"].detail
    assert second["dictionary"].action is CopyAction.UNCHANGED
    world.portal_server.actions.clear()
    world.sync()
    assert world.portal_server.actions == []


def test_a_new_attachment_is_added_and_copied(world: World) -> None:
    world.copy()
    attachments = world.view["metadata"]["attachments"]
    attachments.append({"assetId": "new-asset", "filename": "notes.pdf", "name": "Notes"})
    world.files["new-asset"] = b"pdf bytes"
    world.sync()  # adds it as a link to the source
    assert any(url.endswith("/files/new-asset?filename=notes.pdf") for url in world.urls())
    world.copy()
    assert all(url.startswith(UPLOAD_HOST) for url in world.urls())
    assert any(url.endswith(".pdf") for url in world.urls())
    world.portal_server.actions.clear()
    world.sync()
    assert world.portal_server.actions == []


def test_a_resource_the_curator_deleted_stays_deleted(world: World) -> None:
    world.copy()
    record = world.portal_server.records[RECORD_ID]
    record["resources"] = [r for r in record["resources"] if r["id"] != DICTIONARY]
    world.files["5768529e-527a-4a55-a5fa-31b6e6b60499"] = b"new xls bytes"
    assert world.copy()["dictionary"].action is CopyAction.SKIPPED
    world.sync()
    assert DICTIONARY not in {r["id"] for r in record["resources"]}


def test_a_failed_file_doesnt_stop_the_others(world: World) -> None:
    del world.files["5768529e-527a-4a55-a5fa-31b6e6b60499"]
    results = world.copy()
    assert results["dictionary"].action is CopyAction.FAILED
    assert results["rows"].action is CopyAction.UPLOADED
    assert world.store.current_publication(ENTRY.slug) is not None  # the CSV is recorded


def test_dry_run_uploads_nothing(world: World) -> None:
    world.portal_server.actions.clear()
    assert {r.action for r in world.copy(dry_run=True).values()} == {CopyAction.DRY_RUN}
    assert world.portal_server.actions == []
    assert world.store.publications == {}


def test_an_export_with_no_rows_is_refused(world: World) -> None:
    world.csv = b"program,amount\n"
    results = world.copy()
    assert results["rows"].action is CopyAction.FAILED
    assert "no rows" in results["rows"].detail
    assert world.resource(ROWS)["url"].endswith("/rows.csv")


def test_a_renamed_attachment_is_uploaded_again_under_its_new_name(world: World) -> None:
    world.copy()
    [attachment] = world.view["metadata"]["attachments"]
    attachment["filename"] = "DCLA-Data-Dictionary-2026.xls"
    result = world.copy()["dictionary"]
    assert result.action is CopyAction.UPLOADED
    assert "/DCLA-Data-Dictionary-2026-" in result.detail
    world.portal_server.actions.clear()
    world.sync()
    assert world.portal_server.actions == []


def test_a_renamed_blob_attachment_is_uploaded_again_under_its_new_name(world: World) -> None:
    """An attachment with only a blobId has no file name in its URL. Its name comes from
    the resource, which sync renames when upstream does."""
    world.view["metadata"]["attachments"] = [
        {"blobId": "b1", "filename": "dictionary.xls", "name": "dictionary.xls"}
    ]
    world.files["b1"] = b"xls bytes"
    world.sync()  # replaces the asset attachment with the blob one
    world.copy()
    world.view["metadata"]["attachments"][0]["name"] = "dictionary-2026.xls"
    world.sync()
    result = world.copy()["dictionary"]
    assert result.action is CopyAction.UPLOADED
    assert "/dictionary-2026-" in result.detail
    assert world.copy()["dictionary"].action is CopyAction.UNCHANGED


def forget_filenames(world: World) -> None:
    """Make the recorded copies look like ones made before file names were recorded."""
    for entry in world.store.publications[ENTRY.slug][-1].resources.values():
        entry.pop("filename", None)


def test_copies_recorded_without_a_name_upload_again_only_when_it_cant_be_known(
    world: World,
) -> None:
    world.copy()
    forget_filenames(world)
    # The CSV export and an assetId attachment carry their names in the source URL.
    assert {r.action for r in world.copy().values()} == {CopyAction.UNCHANGED}

    world.view["metadata"]["attachments"] = [
        {"blobId": "b1", "filename": "dictionary.xls", "name": "dictionary.xls"}
    ]
    world.files["b1"] = b"xls bytes"
    world.sync()
    world.copy()
    forget_filenames(world)
    world.view["metadata"]["attachments"][0]["name"] = "dictionary-2026.xls"
    world.sync()
    # A blob attachment's earlier name is unknown, so it uploads once under the current one.
    result = world.copy()["dictionary"]
    assert result.action is CopyAction.UPLOADED
    assert "/dictionary-2026-" in result.detail
    assert world.copy()["dictionary"].action is CopyAction.UNCHANGED
