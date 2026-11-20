"""The four sync steps end to end, with a fake database and fake HTTP services, using the
recorded DCLA Programs Funding view and its canonical portal record."""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import httpx
import pytest
from fakes import FakeServer, FakeStore, fixture

from harvester.config import Config, MirrorEntry, SocrataSource, load_config
from harvester.identity import Bound, Create
from harvester.merge.plan import Mode
from harvester.seed import ReviewedSeed, SeedOutOfDate, report_entry, reviewed
from harvester.sources.socrata import map_view
from harvester.steps import (
    ColdStartRefused,
    Run,
    StepError,
    SyncAction,
    fetch_upstream,
    normalizer,
    plan_sync,
    read_portal,
    sync,
)
from harvester.targets.portaljs import LAST_UPDATED_EXTRA, RETIRED_EXTRAS, PortalJS

CONFIG = load_config(Path(__file__).resolve().parents[1] / "datasets.yml")


@pytest.fixture(autouse=True)
def no_retry_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_sleep(_: float) -> None:
        pass

    monkeypatch.setattr("harvester.http.time.sleep", no_sleep)


def _mirror(slug: str) -> MirrorEntry:
    entry = CONFIG.entry(slug)
    assert isinstance(entry, MirrorEntry)
    return entry


ENTRY = _mirror("dcla-programs-funding")
RECORD_ID = "d373cc35-0ed1-4914-a86e-cca6e4e2c0e7"
VIEW = fixture("socrata/y6fv-k6p7.json")
RECORD = fixture(f"portal/{RECORD_ID}.json")


def setup(
    *, view: Any = VIEW, record: dict[str, Any] | None = RECORD
) -> tuple[FakeServer, FakeStore, httpx.Client, PortalJS]:
    server = FakeServer(views={"y6fv-k6p7": view})
    if record is not None:
        server.records[record["id"]] = copy.deepcopy(record)
    client = server.client()
    portal = PortalJS.from_config(client, CONFIG.target, api_key="key")
    return server, FakeStore(), client, portal


def run_all(run: Run, server: FakeServer, store: FakeStore, client: httpx.Client, portal: PortalJS):  # type: ignore[no-untyped-def]
    upstream = fetch_upstream(run, http=client, store=store, app_token=None)
    state = read_portal(run, portal=portal, store=store)
    plan = plan_sync(run, upstream, state, store=store)
    return upstream, state, plan, sync(run, upstream, state, plan, portal=portal, store=store)


def make_run(
    dry_run: bool,
    *,
    allow_cold_start: bool = False,
    entry: MirrorEntry = ENTRY,
    config: Config = CONFIG,
) -> Run:
    return Run(config, entry, "run-1", dry_run=dry_run, allow_cold_start=allow_cold_start)


def test_first_dry_run_against_an_existing_record_changes_nothing() -> None:
    server, store, client, portal = setup()
    upstream, state, plan, result = run_all(make_run(True), server, store, client, portal)
    assert upstream.status == 200 and upstream.theirs is not None
    assert state.identity == Bound(record_id=RECORD_ID, new_binding=True)
    assert plan.mode is Mode.COLD_START and plan.is_empty
    assert result.action is SyncAction.DRY_RUN
    assert server.writes == []
    assert store.snapshots == {} and store.bindings == {}  # a dry run advances nothing
    assert store.decisions[0][2] is True  # decisions recorded, flagged as a dry run


def test_real_cold_start_is_refused_unless_allowed() -> None:
    server, store, client, portal = setup()
    with pytest.raises(ColdStartRefused):
        run_all(make_run(False), server, store, client, portal)
    assert store.snapshots == {}

    _, _, _, result = run_all(make_run(False, allow_cold_start=True), server, store, client, portal)
    assert result.action is SyncAction.NONE  # adopted as-is, nothing written
    assert server.writes == []
    assert store.bindings == {"dcla-programs-funding": RECORD_ID}
    assert result.snapshot_advanced


def test_upstream_change_to_an_untouched_field_is_written() -> None:
    """The record's title matches upstream, so an upstream retitle reaches the portal."""
    server, store, client, portal = setup()
    run_all(make_run(False, allow_cold_start=True), server, store, client, portal)  # seed base

    server.views["y6fv-k6p7"] = {**VIEW, "name": "DCLA Programs Funding (revised)"}
    _, _, plan, result = run_all(make_run(False), server, store, client, portal)
    assert plan.mode is Mode.NORMAL
    # The CSV resource is named after the dataset, so it's renamed too. The first normal run
    # also drops the old harvester's timestamp extra, once.
    assert set(plan.changes) == {"title", "resources", "extras"}
    [(action, body)] = server.writes
    assert action == "package_patch"
    assert body["title"] == "DCLA Programs Funding (revised)"
    assert "notes" not in body
    csv = next(r for r in body["resources"] if r["url"].endswith("/rows.csv"))
    live_csv = next(r for r in RECORD["resources"] if r["url"].endswith("/rows.csv"))
    assert csv["name"] == "DCLA Programs Funding (revised)"
    assert csv["id"] == live_csv["id"]  # updated in place, not recreated
    extra_keys = {e["key"] for e in body["extras"]}
    assert extra_keys >= {"Source URL", "Category", LAST_UPDATED_EXTRA}
    assert "Last Harvested At" not in extra_keys
    assert result.snapshot_advanced
    assert len(store.snapshots["dcla-programs-funding"]) == 2


def test_upstream_change_to_curated_notes_is_kept_off_the_portal() -> None:
    """A curator rewrote this record's notes ("Harvested from NYC Open Data. ..."), so an
    upstream change to the description is a conflict: reported, and the curated text kept."""
    server, store, client, portal = setup()
    run_all(make_run(False, allow_cold_start=True), server, store, client, portal)

    server.views["y6fv-k6p7"] = {**VIEW, "description": "Upstream revised the description."}
    _, _, plan, _ = run_all(make_run(False), server, store, client, portal)
    assert [d.field for d in plan.conflicts] == ["notes"]
    assert "notes" not in plan.changes
    assert all("notes" not in body for _, body in server.writes)


def test_failed_write_leaves_the_snapshot_alone() -> None:
    server, store, client, portal = setup()
    run_all(make_run(False, allow_cold_start=True), server, store, client, portal)
    server.views["y6fv-k6p7"] = {**VIEW, "description": "Changed."}
    server.write_status = 500
    with pytest.raises(Exception, match="package_patch failed"):
        run_all(make_run(False), server, store, client, portal)
    assert len(store.snapshots["dcla-programs-funding"]) == 1  # base unchanged, retried next run


def test_removed_dataset_is_recorded_and_stops_before_planning() -> None:
    _, store, client, portal = setup(view=404)
    run = make_run(True)
    upstream = fetch_upstream(run, http=client, store=store, app_token=None)
    assert (upstream.status, upstream.theirs) == (404, None)
    assert store.fetches[-1] == {"slug": "dcla-programs-funding", "status": 404, "error": None}
    assert store.statuses["dcla-programs-funding"].failing_since is not None
    state = read_portal(run, portal=portal, store=store)
    with pytest.raises(StepError):
        plan_sync(run, upstream, state, store=store)


def test_timeout_is_recorded_without_a_status() -> None:
    _, store, client, _ = setup(view=httpx.ReadTimeout("slow"))
    upstream = fetch_upstream(make_run(True), http=client, store=store, app_token=None)
    assert (upstream.status, upstream.error) == (None, "ReadTimeout")
    assert store.statuses["dcla-programs-funding"].failing_since is None  # no information


@pytest.mark.parametrize(
    ("private", "org", "owner_org"),
    [
        (False, None, "cultureapolicy"),  # the default: Culture and Arts Policy Institute
        (True, "cultureapolicy--flushing-town-hall", "cultureapolicy--flushing-town-hall"),
    ],
)
def test_new_dataset_is_created_and_bound(private: bool, org: str | None, owner_org: str) -> None:
    raw = CONFIG.model_dump(mode="json")
    raw["datasets"] = [
        {
            "slug": "brand-new",
            "source": {
                "type": "socrata",
                "url": "https://data.cityofnewyork.us",
                "id": "y6fv-k6p7",
            },
            "portal": {"private": private, "org": org},
        }
    ]
    config = Config.model_validate(raw)
    entry = config.entry("brand-new")
    assert isinstance(entry, MirrorEntry)
    server, store, client, portal = setup(record=None)

    _, state, plan, result = run_all(
        make_run(False, entry=entry, config=config), server, store, client, portal
    )
    assert state.identity == Create(name="cultureapolicy--y6fv-k6p7")
    assert plan.mode is Mode.CREATE
    [(action, body)] = server.writes
    assert action == "package_create"
    assert body["name"] == "cultureapolicy--y6fv-k6p7"
    assert "tags" not in body  # tags are pinned: never sent, not even on creation
    assert body["groups"] == [{"name": "cultureapolicy-group--harvesters"}]  # the default
    assert body.get("private", False) is private  # omitted means CKAN's default, public
    assert body["owner_org"] == owner_org
    assert result.action is SyncAction.CREATED
    assert store.bindings == {"brand-new": "new-record-id"}


def reviewed_seed(server: FakeServer, take: set[str]) -> ReviewedSeed:
    """A seed file as the report would write it today, with `take` set to take_upstream."""
    norm = normalizer(CONFIG, ENTRY)
    assert isinstance(ENTRY.source, SocrataSource)
    entry = report_entry(
        ours=norm(server.records[RECORD_ID]),
        theirs=norm(map_view(server.views["y6fv-k6p7"], ENTRY.source)),
        duplicate=None,
        pinned=CONFIG.pinned_fields(ENTRY),
        retired_extras=RETIRED_EXTRAS,
    )
    for field in take:
        entry.fields[field].decision = "take_upstream"
    return reviewed(entry)


def test_seed_run_applies_only_reviewed_fields_then_syncs_normally() -> None:
    """The seed replaces the cold start for records that predate the pipeline."""
    server, store, client, portal = setup()
    seed = reviewed_seed(server, {"notes"})
    run = make_run(False)
    upstream = fetch_upstream(run, http=client, store=store, app_token=None)
    state = read_portal(run, portal=portal, store=store)
    plan = plan_sync(run, upstream, state, store=store, seed=seed)
    assert plan.mode is Mode.SEED
    result = sync(run, upstream, state, plan, portal=portal, store=store)

    [(action, body)] = server.writes
    assert action == "package_patch"
    assert body["notes"].startswith("Dataset contains the annual DCLA")  # taken from upstream
    assert "title" not in body and "groups" not in body  # not listed, or pinned: untouched
    assert result.snapshot_advanced
    assert store.bindings == {"dcla-programs-funding": RECORD_ID}

    # Running the seed again (say, after another dataset failed) ignores it here: this
    # dataset is seeded, and with nothing changed upstream it writes nothing.
    server.records[RECORD_ID]["notes"] = body["notes"]
    server.records[RECORD_ID]["extras"] = body["extras"]
    server.writes.clear()
    upstream = fetch_upstream(run, http=client, store=store, app_token=None)
    state = read_portal(run, portal=portal, store=store)
    plan = plan_sync(run, upstream, state, store=store, seed=seed)
    assert plan.mode is Mode.NORMAL and plan.is_empty


def test_seed_is_refused_if_upstream_changed_after_review() -> None:
    server, store, client, portal = setup()
    seed = reviewed_seed(server, {"notes"})
    server.views["y6fv-k6p7"] = {**VIEW, "description": "Changed after the review."}
    run = make_run(False)
    upstream = fetch_upstream(run, http=client, store=store, app_token=None)
    state = read_portal(run, portal=portal, store=store)
    with pytest.raises(SeedOutOfDate, match="notes changed since it was reviewed"):
        plan_sync(run, upstream, state, store=store, seed=seed)
    assert server.writes == []


def test_cold_start_after_reset_snapshot_is_allowed() -> None:
    """A record the pipeline has synced before keeps its binding, so after a reset (e.g.
    a portal restore) the next real run adopts it instead of failing every day."""
    server, store, client, portal = setup()
    store.bindings["dcla-programs-funding"] = RECORD_ID  # synced before; snapshots deleted
    _, _, plan, result = run_all(make_run(False), server, store, client, portal)
    assert plan.mode is Mode.COLD_START
    assert result.action is SyncAction.NONE and server.writes == []
    assert result.snapshot_advanced
