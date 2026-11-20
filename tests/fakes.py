"""In-memory stand-ins for the database and the HTTP services, for step and Dagster tests."""

from __future__ import annotations

import copy
import json
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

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
    )  # slug -> publications in order; the last is current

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

    def published_row_count(self, slug: str) -> int | None:
        publication = self.current_publication(slug)
        return publication.row_count if publication else None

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
    raise); `records` maps a CKAN id or name to a package.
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


def fixture(path: str) -> dict[str, Any]:
    return json.loads((FIXTURES / path).read_text())
