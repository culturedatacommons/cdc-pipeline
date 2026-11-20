"""Publishing a derived dataset's build to the portal (design §17.5). No Dagster here.

1. Refuse without a license (§14.13), before anything is created.
2. Find the record with `steps.read_portal`. If there isn't one yet, create it through the
   normal merge, so it's made with the entry's name, organization, and visibility.
3. Upload the build's files, unless this build is already the one on the portal. A file
   that's already a resource on the record is replaced in place: same resource id, new
   URL. A new output becomes a new resource. A resource a curator deleted stays deleted,
   for every later build. Creating the record commits first, and a retry after a failed
   upload reuses the resources that attempt left, so nothing is duplicated.
4. Merge the metadata three ways, as for a mirror. "Theirs" is the entry's `metadata:`,
   the uploaded resources, and the lineage extras. Curators' edits survive.
5. Mark the build published.

Resources are matched by their CKAN resource id (`targets.portaljs.upload_key`), so a
curator can rename one or edit its description and keep the edit.
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Any, Protocol, cast

import duckdb

from harvester.config import (
    AirtableSource,
    Config,
    DerivedEntry,
    FileSource,
    InputEntry,
    SocrataSource,
)
from harvester.data.build import Build, Publication, data_dictionary, render
from harvester.data.tables import sql_literal
from harvester.identity import Bound, Create, Fail
from harvester.steps import (
    PortalState,
    Run,
    StateStore,
    StepError,
    SyncResult,
    Upstream,
    normalizer,
    plan_sync,
    read_portal,
    sync,
)
from harvester.targets.portaljs import UPLOAD_HOST, PortalJS

DERIVED_FROM_EXTRA = "Derived From"
TRANSFORM_EXTRA = "Transform"
BUILD_EXTRA = "Build"
LABELS = {"csv": "CSV", "geojson": "GeoJSON", "parquet": "Parquet"}
DICTIONARY = "dictionary"


class PublishStore(StateStore, Protocol):
    def current_publication(self, slug: str) -> Publication | None: ...
    def mark_published(
        self, slug: str, fingerprint: str, resources: Mapping[str, Mapping[str, str]]
    ) -> None: ...


@dataclass(frozen=True)
class OutputFile:
    key: str  # an output format, or "dictionary"
    filename: str
    name: str
    format: str


@dataclass(frozen=True)
class PublishResult:
    record_id: str | None  # None in a dry run that would create the record
    created: bool
    uploads: tuple[str, ...]  # output keys uploaded, or that would be in a dry run
    sync: SyncResult


def output_files(entry: DerivedEntry) -> list[OutputFile]:
    """The files a build publishes: each output format, then the data dictionary."""
    title = entry.metadata.title
    files = [
        OutputFile(fmt, f"{entry.slug}.{fmt}", f"{title} ({LABELS[fmt]})", LABELS[fmt])
        for fmt in entry.outputs
    ]
    dictionary = f"{entry.slug}-data-dictionary.csv"
    files.append(OutputFile(DICTIONARY, dictionary, f"{title}: data dictionary", "CSV"))
    return files


def transform_url(entry: DerivedEntry, env: Mapping[str, str] = os.environ) -> str | None:
    """A link to the transform at the commit that published it. Only in GitHub Actions:
    a local run may have uncommitted SQL, and a link to a commit would misstate it."""
    server, repo, sha = (
        env.get(k) for k in ("GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_SHA")
    )
    return f"{server}/{repo}/blob/{sha}/{entry.transform}" if server and repo and sha else None


def publish(
    run: Run,
    build: Build,
    *,
    portal: PortalJS,
    open_store: Callable[[], AbstractContextManager[PublishStore]],
    con: duckdb.DuckDBPyConnection,
    transform: str | None,
) -> PublishResult:
    """`open_store` opens a store in its own transaction, committed when the block exits
    cleanly. Creating the record commits before any file is uploaded, so a failed upload
    can't roll back the binding to a record that already exists on the portal."""
    entry = run.entry
    if not isinstance(entry, DerivedEntry):
        raise StepError(f"{run.slug} isn't a derived dataset")
    if build.status == "failed" or build.output_path is None:
        raise StepError(f"{run.slug}: a failed build is never published")
    license_id = entry.license_to_publish()
    files = output_files(entry)

    def theirs(resources: Mapping[str, Mapping[str, str]]) -> Upstream:
        package = _package(run.config, entry, build, files, resources, license_id, transform)
        return Upstream(200, None, normalizer(run.config, entry)(package), stale_due=False)

    def merge(store: PublishStore, state: PortalState, upstream: Upstream) -> SyncResult:
        plan = plan_sync(run, upstream, state, store=store)
        return sync(run, upstream, state, plan, portal=portal, store=store)

    with open_store() as store:
        current = store.current_publication(entry.slug)
        state = read_portal(run, portal=portal, store=store)
        if isinstance(state.identity, Fail):
            raise StepError(f"{run.slug}: {state.identity.reason}")
        created = isinstance(state.identity, Create)
        if created:
            # Create the record first, without files, so there's a record to upload to.
            result = merge(store, state, theirs({}))
            if run.dry_run:
                uploads = tuple(f.key for f in files)
                return PublishResult(None, True, uploads, result)

    is_current = current is not None and current.fingerprint == build.fingerprint
    uploads = () if is_current else tuple(f.key for f in files)
    resources = dict(current.resources) if current else {}
    with open_store() as store:
        state = read_portal(run, portal=portal, store=store)
        if not isinstance(state.identity, Bound):
            raise StepError(f"{run.slug}: the record should exist by now")
        record_id = state.identity.record_id
        if uploads and not run.dry_run:
            resources = _upload(con, entry, build, files, resources, portal, record_id, state.raw)
            state = read_portal(run, portal=portal, store=store)
        result = merge(store, state, theirs(resources))
        if uploads and not run.dry_run:
            store.mark_published(entry.slug, build.fingerprint, resources)
    return PublishResult(record_id, created, uploads, result)


def _upload(
    con: duckdb.DuckDBPyConnection,
    entry: DerivedEntry,
    build: Build,
    files: list[OutputFile],
    published: Mapping[str, Mapping[str, str]],
    portal: PortalJS,
    record_id: str,
    live: Mapping[str, Any] | None,
) -> dict[str, dict[str, str]]:
    """Upload each file, replacing the resource it went to before. Returns the resources
    to record as published, including ones a curator deleted, so later builds skip them
    too."""
    assert build.output_path is not None
    con.execute("install spatial; load spatial")
    con.execute(
        "create or replace table output as"
        f" select * from read_parquet({sql_literal(build.output_path)})"
    )
    on_record = cast(list[Mapping[str, Any]], (live or {}).get("resources") or [])
    ids = {r.get("id") for r in on_record}
    uploaded: dict[str, dict[str, str]] = {}
    for file in files:
        earlier = published.get(file.key)
        if earlier and earlier["id"] not in ids:
            uploaded[file.key] = dict(earlier)  # a curator deleted it: keep skipping it
            continue
        resource_id = earlier["id"] if earlier else _left_by_failed_attempt(on_record, file)
        content = data_dictionary(con, entry) if file.key == DICTIONARY else render(con, file.key)
        written = portal.upload(
            record_id,
            content,
            filename=file.filename,
            name=file.name,
            format=file.format,
            resource_id=resource_id,
        ).result
        assert written is not None
        uploaded[file.key] = {"id": str(written["id"]), "url": str(written["url"])}
    return uploaded


def _left_by_failed_attempt(resources: list[Mapping[str, Any]], file: OutputFile) -> str | None:
    """A resource an earlier, failed publish made for this file, so a retry reuses it
    instead of adding a duplicate: one whose upload finished (its URL carries the file
    name), or one created whose file never arrived (no URL yet, same name)."""
    stem, ext = file.filename.rsplit(".", 1)
    uploaded = re.compile(rf"{re.escape(UPLOAD_HOST)}resources/[^/]+/{re.escape(stem)}-\w+\.{ext}$")
    for resource in resources:
        url = str(resource.get("url") or "")
        if uploaded.match(url) or (not url and resource.get("name") == file.name):
            return str(resource["id"])
    return None


def _package(
    config: Config,
    entry: DerivedEntry,
    build: Build,
    files: list[OutputFile],
    resources: Mapping[str, Mapping[str, str]],
    license_id: str,
    transform: str | None,
) -> dict[str, Any]:
    """What the build says the record should be, in CKAN's shape."""
    extras = {
        DERIVED_FROM_EXTRA: "; ".join(_input_link(config, slug) for slug in entry.inputs),
        BUILD_EXTRA: build.fingerprint[:12],
    }
    if transform:
        extras[TRANSFORM_EXTRA] = transform
    return {
        "title": entry.metadata.title,
        "notes": entry.metadata.notes,
        "license_id": license_id,
        "tags": [{"name": tag} for tag in entry.metadata.tags],
        "resources": [
            {"url": resources[f.key]["url"], "name": f.name, "format": f.format}
            for f in files
            if f.key in resources
        ],
        "extras": [{"key": key, "value": value} for key, value in extras.items()],
    }


def _input_link(config: Config, slug: str) -> str:
    """Where an input comes from, for the `Derived From` extra: its `link` if it has one,
    otherwise its source's URL."""
    entry = config.entry(slug)
    if isinstance(entry, InputEntry) and entry.link:
        return entry.link
    source = getattr(entry, "source", None)
    if isinstance(source, SocrataSource):
        return source.source_url
    if isinstance(source, AirtableSource):
        return f"https://airtable.com/{source.base}/{source.table}"
    if isinstance(source, FileSource):
        return source.url
    return slug  # another derived dataset, or a portal record
