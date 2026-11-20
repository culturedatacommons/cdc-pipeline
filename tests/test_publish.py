"""Publishing a derived build, against a fake portal that keeps state like CKAN does."""

from __future__ import annotations

import copy
import itertools
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from fakes import FakeStore, transaction
from test_build import CONFIG, INPUT, REPO, ROWS, airtable_row, load_input

from harvester.config import Config, DerivedEntry
from harvester.data.build import Build, build
from harvester.data.tables import connect
from harvester.publish import publish, transform_url
from harvester.steps import Run, StepError, SyncAction
from harvester.targets.portaljs import PortalError, PortalJS

SLUG = "queens-arts-organizations"


class FakePortal:
    """package_show/create/patch and the upload actions, over records kept in memory."""

    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}
        self.actions: list[str] = []
        self.files: dict[str, bytes] = {}  # object key -> uploaded bytes
        self.failing_puts: set[int] = set()  # which uploads (1st, 2nd, ...) fail
        self._puts = 0
        self._ids = (f"id-{n}" for n in itertools.count(1))
        self._suffixes = itertools.count(0x9BE631)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "PUT":
            self._puts += 1
            if self._puts in self.failing_puts:
                return httpx.Response(500, text="storage unavailable")
            self.files[request.url.path.removeprefix("/put/")] = request.content
            return httpx.Response(200)
        action = request.url.path.rsplit("/", 1)[-1]
        if action == "package_show":
            wanted = request.url.params["id"]
            found = [r for r in self.records.values() if wanted in (r["id"], r["name"])]
            if not found:
                return httpx.Response(
                    404, json={"success": False, "error": {"message": "Not found"}}
                )
            return ok(copy.deepcopy(found[0]))
        self.actions.append(action)
        body = json.loads(request.content)
        if action == "package_create":
            record: dict[str, Any] = {
                "resources": [],
                "extras": [],
                "groups": [],
                "tags": [],
                **body,
                "id": next(self._ids),
            }
            self.records[str(record["id"])] = record
            return ok(record)
        if action == "package_patch":
            self.records[body["id"]].update(body)
            return ok(self.records[body["id"]])
        if action == "resource_create":
            resource = {"id": next(self._ids), "url": "", **body}
            self.records[body["package_id"]]["resources"].append(resource)
            return ok(self._presign(resource["id"], body["filename"], result=resource))
        if action == "resource_upload":
            return ok(self._presign(body["id"], body["filename"]))
        if action == "resource_patch":
            resource = self._resource(body["id"])
            resource.update(body)
            return ok(resource)
        raise AssertionError(f"unexpected action {action}")

    def _presign(
        self, rid: str, filename: str, result: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        stem, ext = filename.rsplit(".", 1)
        # A new key for every upload, with a six-character suffix as PortalJS makes them.
        key = f"resources/{rid}/{stem}-{next(self._suffixes):06x}.{ext}"
        return {
            **(result or {}),
            "presigned_url": f"https://r2.example/put/{key}",
            "object_key": key,
        }

    def _resource(self, rid: str) -> dict[str, Any]:
        return next(r for rec in self.records.values() for r in rec["resources"] if r["id"] == rid)

    def only_record(self) -> dict[str, Any]:
        [record] = self.records.values()
        return record


def ok(result: Any) -> httpx.Response:
    return httpx.Response(200, json={"success": True, "result": result})


def licensed_config(**portal: Any) -> tuple[Config, DerivedEntry]:
    raw = CONFIG.model_dump(mode="json")
    for entry in raw["datasets"]:
        if entry["slug"] == SLUG:
            entry["metadata"] = {
                "title": "Queens Arts",
                "notes": "Organizations.",
                "license_id": "cc-by",
            }
            entry["portal"].update(portal)
    config = Config.model_validate(raw)
    entry = config.entry(SLUG)
    assert isinstance(entry, DerivedEntry)
    return config, entry


class World:
    """One fake portal, store, and storage folder, published to repeatedly."""

    def __init__(self, tmp_path: Path, **portal: Any) -> None:
        self.tmp_path = tmp_path
        self.server = FakePortal()
        self.store = FakeStore()
        self.config, self.entry = licensed_config(**portal)

    def build(self, rows: list[dict[str, Any]] = ROWS) -> Build:
        load_input(self.store, self.tmp_path, rows)
        return build(
            self.entry,
            store=self.store,
            con=connect(),
            root=str(self.tmp_path),
            repo=REPO,
            run_id="r",
        )

    def publish(self, built: Build, *, dry_run: bool = False, entry: DerivedEntry | None = None):  # type: ignore[no-untyped-def]
        portal = PortalJS.from_config(
            httpx.Client(transport=httpx.MockTransport(self.server)),
            self.config.target,
            api_key="k",
        )
        run = Run(self.config, entry or self.entry, "run-1", dry_run=dry_run)
        return publish(
            run,
            built,
            portal=portal,
            open_store=lambda: transaction(self.store),
            con=connect(),
            transform="https://github.com/x/blob/abc/t.sql",
        )


def test_dry_run_with_no_record_sends_nothing(tmp_path: Path) -> None:
    world = World(tmp_path)
    result = world.publish(world.build(), dry_run=True)
    assert (result.created, result.record_id, result.sync.action) == (
        True,
        None,
        SyncAction.DRY_RUN,
    )
    assert result.uploads == ("csv", "geojson", "dictionary")
    assert world.server.actions == []
    assert world.store.current_publication(SLUG) is None


def test_first_publish_creates_the_record_and_uploads_every_file(tmp_path: Path) -> None:
    world = World(tmp_path, org="cultureapolicy--flushing-town-hall")
    built = world.build()
    result = world.publish(built)

    record = world.server.only_record()
    assert result.created and result.record_id == record["id"]
    assert record["name"] == "cultureapolicy--queens-arts-organizations"
    assert record["owner_org"] == "cultureapolicy--flushing-town-hall"
    assert record["private"] is True
    assert (record["title"], record["notes"], record["license_id"]) == (
        "Queens Arts",
        "Organizations.",
        "cc-by",
    )
    extras = {e["key"]: e["value"] for e in record["extras"]}
    assert extras["Derived From"] == "https://flushingtownhall.github.io/Queens-Arts-Map/"
    assert extras["Build"] == built.fingerprint[:12]
    assert extras["Transform"] == "https://github.com/x/blob/abc/t.sql"
    assert [(r["name"], r["format"]) for r in record["resources"]] == [
        ("Queens Arts (CSV)", "CSV"),
        ("Queens Arts (GeoJSON)", "GeoJSON"),
        ("Queens Arts: data dictionary", "CSV"),
    ]
    assert all(
        r["url"].startswith("https://blob.datopian.com/resources/") for r in record["resources"]
    )

    csv_key = record["resources"][0]["url"].removeprefix("https://blob.datopian.com/")
    assert world.server.files[csv_key].startswith(b"org_name,category")
    publication = world.store.current_publication(SLUG)
    assert publication is not None and publication.fingerprint == built.fingerprint
    assert world.store.bindings == {SLUG: record["id"]}


def test_republishing_the_same_build_uploads_and_writes_nothing(tmp_path: Path) -> None:
    world = World(tmp_path)
    built = world.build()
    world.publish(built)
    before = len(world.server.actions)
    result = world.publish(world.build())  # same rows: the build is reused
    assert result.uploads == ()
    assert result.sync.action is SyncAction.NONE
    assert len(world.server.actions) == before


def test_new_build_replaces_files_in_place_and_keeps_curator_edits(tmp_path: Path) -> None:
    world = World(tmp_path)
    world.publish(world.build())
    record = world.server.only_record()
    first = [(r["id"], r["url"]) for r in record["resources"]]
    record["title"] = "Queens Arts and Culture"  # curators' edits on the portal
    record["resources"][0]["name"] = "Organizations (CSV)"
    record["resources"][0]["description"] = "One row per organization."

    second = world.build([*ROWS, airtable_row("recC", **{"Org Name": "New Org"})])
    result = world.publish(second)

    record = world.server.only_record()
    assert result.uploads == ("csv", "geojson", "dictionary")
    assert [r["id"] for r in record["resources"]] == [rid for rid, _ in first]  # same resources
    assert all(r["url"] != url for r, (_, url) in zip(record["resources"], first, strict=True))
    assert record["title"] == "Queens Arts and Culture"
    assert record["resources"][0]["name"] == "Organizations (CSV)"
    assert record["resources"][0]["description"] == "One row per organization."
    assert {e["key"]: e["value"] for e in record["extras"]}["Build"] == second.fingerprint[:12]
    assert (
        b"New Org"
        in world.server.files[
            record["resources"][0]["url"].removeprefix("https://blob.datopian.com/")
        ]
    )


def test_a_resource_the_curator_deleted_stays_deleted(tmp_path: Path) -> None:
    world = World(tmp_path)
    world.publish(world.build())
    record = world.server.only_record()
    record["resources"] = [r for r in record["resources"] if r["format"] != "GeoJSON"]

    for extra in ("Second Org", "Third Org"):  # every later build, not just the next one
        world.publish(world.build([*ROWS, airtable_row("recC", **{"Org Name": extra})]))
        assert [r["format"] for r in world.server.only_record()["resources"]] == ["CSV", "CSV"]


@pytest.mark.parametrize("failing_put", [1, 2])
def test_retry_after_a_failed_first_publish_reuses_the_record_and_resources(
    tmp_path: Path, failing_put: int
) -> None:
    """The first upload fails (a resource created with no file), or the second (one
    resource finished, one half made). Either way the retry finishes the job with exactly
    one record and one resource per file."""
    world = World(tmp_path)
    built = world.build()
    world.server.failing_puts = {failing_put}
    with pytest.raises(PortalError, match="upload PUT"):
        world.publish(built)
    record = world.server.only_record()
    assert world.store.bindings == {SLUG: record["id"]}  # committed before the uploads
    assert world.store.current_publication(SLUG) is None  # the publish itself rolled back

    result = world.publish(built)
    record = world.server.only_record()
    assert not result.created
    assert [(r["format"], bool(r["url"])) for r in record["resources"]] == [
        ("CSV", True),
        ("GeoJSON", True),
        ("CSV", True),
    ]
    assert world.store.current_publication(SLUG) is not None


def test_no_license_refuses_before_anything_is_sent(tmp_path: Path) -> None:
    world = World(tmp_path)
    built = world.build()
    unlicensed = world.entry.model_copy(
        update={"metadata": world.entry.metadata.model_copy(update={"license_id": None})}
    )
    with pytest.raises(ValueError, match="can't be published"):
        world.publish(built, entry=unlicensed)
    assert world.server.actions == []


def test_a_failed_build_is_never_published(tmp_path: Path) -> None:
    world = World(tmp_path)
    failed = Build(SLUG, "fp", "failed", {}, (), None, None)
    with pytest.raises(StepError, match="never published"):
        world.publish(failed)
    assert world.server.actions == []


def test_transform_link_only_in_github_actions() -> None:
    _, entry = licensed_config()
    env = {
        "GITHUB_SERVER_URL": "https://github.com",
        "GITHUB_REPOSITORY": "o/r",
        "GITHUB_SHA": "abc",
    }
    assert (
        transform_url(entry, env)
        == "https://github.com/o/r/blob/abc/transforms/queens_arts_organizations.sql"
    )
    assert transform_url(entry, {}) is None


def test_derived_from_falls_back_to_the_source_url_without_a_link(tmp_path: Path) -> None:
    world = World(tmp_path)
    raw = world.config.model_dump(mode="json")
    for entry in raw["datasets"]:
        if entry["slug"] == INPUT.slug:
            entry["link"] = None
    world.config = Config.model_validate(raw)
    world.publish(world.build())
    extras = {e["key"]: e["value"] for e in world.server.only_record()["extras"]}
    assert extras["Derived From"] == "https://airtable.com/appirTxnn4ahpwSuk/tblgqyoE5TZUzQDKw"
