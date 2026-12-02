"""The four steps that keep one portal record in sync with its upstream: a mirror's
source, or a derived dataset's build (see `harvester.publish`). No Dagster here: the
assets in `harvester.defs` call these, and tests call them with fake services.

1. `fetch_upstream`: fetch and normalize the source's metadata ("theirs"), and record the
   response and whether the source is answering.
2. `read_portal`: work out which portal record the dataset writes to, and read it ("ours").
3. `plan_sync`: run the three-way merge against the last snapshot ("base"), and record
   every decision, dry runs included.
4. `sync`: write the plan to the portal, then advance the snapshot.

Each step gets a `StateStore` already inside a transaction. The caller commits.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum
from typing import Any, Protocol, cast

import httpx

from harvester.config import Config, DerivedEntry, MirrorEntry, SocrataSource, WrittenEntry
from harvester.data.build import Publication
from harvester.http import HttpError
from harvester.identity import (
    Bound,
    Create,
    Fail,
    Identity,
    PortalRecord,
    resolve_identity,
    source_url_of,
)
from harvester.merge.normalize import Record, full_url_key, normalize
from harvester.merge.plan import Mode, Plan, SeedDecisions, build_plan
from harvester.seed import ReviewedSeed, SeedOutOfDate
from harvester.sources import socrata
from harvester.staleness import SourceStatus, next_status
from harvester.targets.portaljs import (
    LAST_UPDATED_EXTRA,
    RETIRED_EXTRAS,
    PortalJS,
    build_payload,
    upload_key,
)


class StateStore(Protocol):
    """The parts of `HarvestStore` the steps use. Tests supply a fake."""

    def binding(self, slug: str) -> str | None: ...
    def bind(self, slug: str, record_id: str, run_id: str) -> None: ...
    def record_fetch(
        self,
        slug: str,
        run_id: str,
        *,
        http_status: int | None,
        duration_ms: int | None,
        payload: Mapping[str, Any] | None,
        error: str | None = None,
    ) -> None: ...
    def latest_snapshot(self, slug: str) -> Record | None: ...
    def advance_snapshot(self, slug: str, run_id: str, theirs: Record) -> bool: ...
    def record_decisions(self, slug: str, run_id: str, plan: Plan, *, dry_run: bool) -> int: ...
    def source_status(self, slug: str) -> SourceStatus | None: ...
    def save_source_status(self, slug: str, status: SourceStatus) -> None: ...
    def current_publication(self, slug: str) -> Publication | None: ...
    def now(self) -> Any: ...


@dataclass(frozen=True)
class Run:
    """What every step needs to know about the run and the dataset."""

    config: Config
    entry: WrittenEntry  # a mirror, or a derived dataset being published
    run_id: str
    dry_run: bool
    # A real (not dry) cold start adopts the portal's values as curated, permanently. That's
    # right for a record the pipeline has synced before (after `reset-snapshot`), but not
    # for one it never has: the records that predate the pipeline would lock in months of
    # stale values. Those go through the reviewed seed. A real cold start of a record with
    # no binding must be allowed explicitly.
    allow_cold_start: bool = False

    @property
    def slug(self) -> str:
        return self.entry.slug


@dataclass(frozen=True)
class Upstream:
    status: int | None  # None: no HTTP response at all
    error: str | None
    theirs: Record | None  # None when the fetch failed
    stale_due: bool  # the source has been gone long enough to mark the record stale
    # Every file upstream lists, by resource key, at its source URL. The portal's copies
    # of them are made from these (`harvester.mirror_files`).
    files: Mapping[str, str] = field(default_factory=dict[str, str])


@dataclass(frozen=True)
class PortalState:
    identity: Identity
    raw: dict[str, Any] | None  # the live record, if bound
    ours: Record | None


class SyncAction(StrEnum):
    NONE = "none"  # nothing to write
    DRY_RUN = "dry_run"
    CREATED = "created"
    WRITTEN = "written"


@dataclass(frozen=True)
class SyncResult:
    action: SyncAction
    record_id: str | None
    payload: Mapping[str, Any] | None  # what was (or, in a dry run, would be) sent
    snapshot_advanced: bool


class ColdStartRefused(Exception):
    pass


class StepError(Exception):
    """A step was reached in a state its blocking check should have stopped."""


# --- Normalization -----------------------------------------------------------------------


def normalizer(config: Config, entry: WrittenEntry) -> Callable[[Mapping[str, Any]], Record]:
    """The same normalization for theirs and ours. Comparing them depends on it."""
    resource_key = resource_key_for(entry)

    def norm(package: Mapping[str, Any]) -> Record:
        return normalize(
            package,
            fields=config.governed_fields(),
            resource_fields=config.defaults.resources.fields,
            resource_key=resource_key,
            volatile_extras=frozenset({LAST_UPDATED_EXTRA}),
        )

    return norm


# --- Steps -------------------------------------------------------------------------------


def fetch_upstream(
    run: Run, *, http: httpx.Client, store: StateStore, app_token: str | None
) -> Upstream:
    entry = run.entry
    if not isinstance(entry, MirrorEntry) or not isinstance(entry.source, SocrataSource):
        raise NotImplementedError(f"{run.slug}: only Socrata mirrors fetch upstream metadata")
    source = entry.source

    started = time.monotonic()
    raw: dict[str, Any] | None = None
    status: int | None
    error: str | None = None
    try:
        raw = socrata.fetch_metadata(http, source, app_token=app_token)
        status = 200
    except HttpError as failure:
        status = failure.status
    except httpx.TransportError as failure:
        status, error = None, type(failure).__name__
    duration_ms = int((time.monotonic() - started) * 1000)

    store.record_fetch(
        run.slug, run.run_id, http_status=status, duration_ms=duration_ms, payload=raw, error=error
    )
    now = store.now()
    source_status = next_status(store.source_status(run.slug), status, now)
    store.save_source_status(run.slug, source_status)

    if not raw:
        return Upstream(status, error, None, source_status.due_for_stale_mark(now))
    package = socrata.map_view(raw, source)
    files = {socrata.resource_key(r["url"]): r["url"] for r in package["resources"]}
    # Each file the portal has copied is upstream's at the copy's URL. Without this, every
    # run would point the resource back at the source.
    copies = _copies(store, entry)
    for resource in package["resources"]:
        copied = copies.get(socrata.resource_key(resource["url"]))
        if copied is not None:
            resource["url"] = copied["url"]
    theirs = normalizer(run.config, entry)(package)
    return Upstream(status, error, theirs, source_status.due_for_stale_mark(now), files)


def read_portal(run: Run, *, portal: PortalJS, store: StateStore) -> PortalState:
    binding = store.binding(run.slug)
    configured = run.entry.portal.id
    create_name = run.config.create_name(run.entry)
    wanted = binding or configured
    by_id = portal.get(wanted) if wanted else None
    by_name = None if wanted else portal.get(create_name)

    entry = run.entry
    source = entry.source if isinstance(entry, MirrorEntry) else None
    identity = resolve_identity(
        binding_id=binding,
        configured_id=configured,
        create_name=create_name,
        expected_source_url=source.source_url if isinstance(source, SocrataSource) else None,
        record_by_id=_portal_record(by_id),
        record_by_name=_portal_record(by_name),
    )
    raw = by_id if isinstance(identity, Bound) else None
    ours = normalizer(run.config, run.entry)(raw) if raw else None
    return PortalState(identity, raw, ours)


def plan_sync(
    run: Run,
    upstream: Upstream,
    portal_state: PortalState,
    *,
    store: StateStore,
    seed: ReviewedSeed | None = None,
) -> Plan:
    """`seed` applies only before a dataset's first snapshot. A dataset that has already
    been seeded ignores it and syncs normally. The seed can safely be run again after a
    partial failure."""
    if upstream.theirs is None:
        raise StepError("upstream wasn't fetched; upstream_reachable should have blocked this")
    if isinstance(portal_state.identity, Fail):
        raise StepError(f"identity failed: {portal_state.identity.reason}")
    base = store.latest_snapshot(run.slug)
    if base is not None:
        # A snapshot taken before a file was copied keys it by its source URL. Re-keyed to
        # the copy, the merge still sees curators' edits to the resource as edits.
        renamed = {
            source_key: upload_key(copied["url"])
            for source_key, copied in _copies(store, run.entry).items()
        }
        resources = {renamed.get(k, k): r for k, r in base.resources.items()}
        base = replace(base, resources=resources)
    decisions: SeedDecisions | None = None
    if seed is not None and base is None and portal_state.ours is not None:
        problems = seed.problems(
            ours=portal_state.ours,
            theirs=upstream.theirs,
            pinned=run.config.pinned_fields(run.entry),
        )
        if problems:
            raise SeedOutOfDate(
                f"{run.slug}: "
                + "; ".join(problems)
                + ". Regenerate the seed report and review it again."
            )
        decisions = seed.decisions
    plan = build_plan(
        base=base,
        ours=portal_state.ours,
        theirs=upstream.theirs,
        pinned=run.config.pinned_fields(run.entry),
        retired_extras=RETIRED_EXTRAS,
        seed=decisions,
        collections=run.config.collections_for(run.entry),
    )
    store.record_decisions(run.slug, run.run_id, plan, dry_run=run.dry_run)
    return plan


def sync(
    run: Run,
    upstream: Upstream,
    portal_state: PortalState,
    plan: Plan,
    *,
    portal: PortalJS,
    store: StateStore,
) -> SyncResult:
    """Write the plan, then advance the snapshot.

    The snapshot advances only after a successful write (or when there was nothing to
    write). If the write raises, the snapshot stays put and the next run recomputes the
    same plan. If the write succeeds but recording the snapshot fails, the next run sees
    the portal already matching upstream, decides "converged", and records it then.
    """
    identity = portal_state.identity
    theirs = upstream.theirs
    if theirs is None or isinstance(identity, Fail):
        raise StepError("sync reached without upstream data or a valid identity")
    never_synced = isinstance(identity, Bound) and identity.new_binding
    if (
        plan.mode is Mode.COLD_START
        and never_synced
        and not run.dry_run
        and not run.allow_cold_start
    ):
        raise ColdStartRefused(
            f"{run.slug} has never been synced and has no snapshot. Records that predate the "
            "pipeline go through the reviewed seed; a real cold start must be allowed explicitly"
        )

    payload = (
        None
        if plan.is_empty
        else build_payload(
            plan,
            ours_raw=portal_state.raw,
            resource_key=resource_key_for(run.entry),
            updated_at=_iso(store.now()),
        )
    )
    if isinstance(identity, Create) and payload is not None:
        payload["name"] = identity.name
        payload["owner_org"] = run.config.create_org(run.entry)
        if run.entry.portal.private:
            payload["private"] = True

    if run.dry_run:
        record_id = identity.record_id if isinstance(identity, Bound) else None
        return SyncResult(SyncAction.DRY_RUN, record_id, payload, snapshot_advanced=False)

    action = SyncAction.NONE
    if isinstance(identity, Create):
        if payload is None:
            raise StepError("a new record needs a non-empty plan")
        created = portal.create(payload).result or {}
        record_id = cast(str, created["id"])
        store.bind(run.slug, record_id, run.run_id)
        action = SyncAction.CREATED
    else:
        record_id = identity.record_id
        if identity.new_binding:
            store.bind(run.slug, record_id, run.run_id)
        if payload is not None:
            portal.write(record_id, payload)
            action = SyncAction.WRITTEN

    advanced = store.advance_snapshot(run.slug, run.run_id, theirs)
    return SyncResult(action, record_id, payload, snapshot_advanced=advanced)


# --- Helpers -----------------------------------------------------------------------------


def resource_key_for(entry: WrittenEntry) -> Callable[[str], str]:
    """How this entry's resources are matched across runs."""
    if isinstance(entry, DerivedEntry):
        return upload_key  # its resources are files it uploads to the portal
    if not isinstance(entry.source, SocrataSource):
        return full_url_key

    def key(url: str) -> str:
        # Files on the portal are matched by resource id, links to the source by path.
        uploaded = upload_key(url)
        return uploaded if uploaded != url else socrata.resource_key(url)

    return key


def _copies(store: StateStore, entry: WrittenEntry) -> Mapping[str, Mapping[str, str]]:
    """A mirror's files copied to the portal, by the source resource key they came from."""
    if not isinstance(entry, MirrorEntry):
        return {}
    copied = store.current_publication(entry.slug)
    return copied.resources if copied else {}


def _portal_record(raw: Mapping[str, Any] | None) -> PortalRecord | None:
    if raw is None:
        return None
    return PortalRecord(
        id=str(raw["id"]), name=str(raw.get("name", "")), source_url=source_url_of(raw)
    )


def _iso(moment: Any) -> str:
    return cast(str, moment.isoformat(timespec="seconds"))
