"""In-memory stand-ins for the database and the HTTP services, for step and Dagster tests."""

from __future__ import annotations

import copy
import itertools
import json
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import httpx

from harvester.data.build import Build, Publication
from harvester.data.tables import TableVersion
from harvester.merge.normalize import Record
from harvester.merge.plan import Plan
from harvester.staleness import SourceStatus
from harvester.store.harvest import record_hash

FIXTURES = Path(__file__).parent / "fixtures"
NOW = datetime(2026, 11, 18, 12, 0, tzinfo=UTC)


@contextmanager
def transaction(store: FakeStore) -> Generator[FakeStore]:
    """Like `Services.store`: changes made inside the block are undone if it raises."""
    saved = copy.deepcopy(store.__dict__)
    try:
        yield store
    except BaseException:
        store.__dict__.clear()
        store.__dict__.update(saved)
        raise


@dataclass
class FakeStore:
    """Implements `harvester.steps.StateStore` with dicts and lists."""

    bindings: dict[str, str] = field(default_factory=dict[str, str])
    fetches: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    snapshots: dict[str, list[Record]] = field(default_factory=dict[str, list[Record]])
    decisions: list[tuple[str, Plan, bool]] = field(default_factory=list[tuple[str, Plan, bool]])
    statuses: dict[str, SourceStatus] = field(default_factory=dict[str, SourceStatus])
    tables: list[TableVersion] = field(default_factory=list[TableVersion])
    builds: list[Build] = field(default_factory=list[Build])
    publications: dict[str, list[Publication]] = field(
        default_factory=dict[str, list[Publication]]
    )  # slug -> publications in order, the last one current

    def binding(self, slug: str) -> str | None:
        return self.bindings.get(slug)

    def bind(self, slug: str, record_id: str, run_id: str) -> None:
        assert slug not in self.bindings, "a binding never changes"
        self.bindings[slug] = record_id

    def record_fetch(
        self,
        slug: str,
        run_id: str,
        *,
        http_status: int | None,
        duration_ms: int | None,
        payload: Mapping[str, Any] | None,
        error: str | None = None,
    ) -> None:
        self.fetches.append({"slug": slug, "status": http_status, "error": error})

    def latest_snapshot(self, slug: str) -> Record | None:
        history = self.snapshots.get(slug)
        return history[-1] if history else None

    def advance_snapshot(self, slug: str, run_id: str, theirs: Record) -> bool:
        history = self.snapshots.setdefault(slug, [])
        if history and record_hash(history[-1]) == record_hash(theirs):
            return False
        history.append(theirs)
        return True

    def record_decisions(self, slug: str, run_id: str, plan: Plan, *, dry_run: bool) -> int:
        self.decisions.append((slug, plan, dry_run))
        return len(plan.fields)

    def source_status(self, slug: str) -> SourceStatus | None:
        return self.statuses.get(slug)

    def save_source_status(self, slug: str, status: SourceStatus) -> None:
        self.statuses[slug] = status

    def latest_table_version(self, slug: str) -> TableVersion | None:
        return next((t for t in reversed(self.tables) if t.slug == slug), None)

    def add_table_version(self, version: TableVersion, run_id: str) -> None:
        self.tables.append(version)

    def passed_build(self, slug: str, fingerprint: str) -> Build | None:
        return next(
            (
                b
                for b in reversed(self.builds)
                if b.slug == slug and b.fingerprint == fingerprint and b.status != "failed"
            ),
            None,
        )

    def current_publication(self, slug: str) -> Publication | None:
        history = self.publications.get(slug)
        return history[-1] if history else None

    def mark_published(
        self, slug: str, fingerprint: str, resources: Mapping[str, Mapping[str, str]]
    ) -> None:
        build = self.passed_build(slug, fingerprint)
        assert build is not None, "no passed build with that fingerprint"
        self.builds[self.builds.index(build)] = replace(build, status="published")
        publication = Publication(
            fingerprint, build.row_count, {k: dict(v) for k, v in resources.items()}
        )
        self.publications.setdefault(slug, []).append(publication)

    def add_build(self, build: Build, run_id: str) -> None:
        self.builds.append(build)

    def now(self) -> datetime:
        return NOW


@dataclass
class FakeServer:
    """Answers Socrata view requests and CKAN actions, and records every portal write.

    `views` maps a Socrata 4x4 to a response (a dict, an int status, or an exception to
    raise). `records` maps a CKAN id or name to a package.
    """

    views: dict[str, Any] = field(default_factory=dict[str, Any])
    records: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])
    writes: list[tuple[str, dict[str, Any]]] = field(
        default_factory=list[tuple[str, dict[str, Any]]]
    )
    write_status: int = 200

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if "/api/views/" in request.url.path:
            view = self.views.get(request.url.path.rsplit("/", 1)[-1].removesuffix(".json"))
            if isinstance(view, Exception):
                raise view
            if isinstance(view, int):
                return httpx.Response(view, text="error")
            return httpx.Response(200, json=view) if view else httpx.Response(404)
        action = request.url.path.rsplit("/", 1)[-1]
        if action == "package_show":
            record = self.records.get(request.url.params["id"])
            if record is None:
                return httpx.Response(
                    404, json={"success": False, "error": {"message": "Not found"}}
                )
            return httpx.Response(200, json={"success": True, "result": record})
        body = json.loads(request.content)
        self.writes.append((action, body))
        if self.write_status != 200:
            return httpx.Response(self.write_status, json={"success": False, "error": "boom"})
        result = {**body, "id": body.get("id") or "new-record-id"}
        return httpx.Response(200, json={"success": True, "result": result})

    def client(self) -> httpx.Client:
        return httpx.Client(transport=httpx.MockTransport(self))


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
            for resource in cast(list[dict[str, Any]], body.get("resources") or []):
                resource.setdefault("id", next(self._ids))  # CKAN gives new resources an id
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


def fixture(path: str) -> dict[str, Any]:
    return json.loads((FIXTURES / path).read_text())
