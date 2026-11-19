"""The generated Dagster definitions: their shape, and one dataset's chain run in-process
with fake services."""

from __future__ import annotations

import copy
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

import dagster as dg
import httpx
from fakes import FakeServer, FakeStore, fixture

from harvester.config import MirrorEntry, load_config
from harvester.defs import build_definitions
from harvester.defs.resources import Services, Settings
from harvester.steps import StateStore

CONFIG = load_config(Path(__file__).resolve().parents[1] / "datasets.yml")
DEFS = build_definitions(CONFIG)
GROUP = "dcla_programs_funding"
RECORD_ID = "d373cc35-0ed1-4914-a86e-cca6e4e2c0e7"


def test_every_mirror_gets_its_chain_and_blocking_checks() -> None:
    repo = DEFS.get_repository_def()
    keys = {key.to_user_string() for key in repo.assets_defs_by_key}
    mirrors = [e for e in CONFIG.datasets if isinstance(e, MirrorEntry)]
    assert len(keys) == len(mirrors) * 4
    assert {
        f"{GROUP}/{name}"
        for name in ("upstream_record", "portal_record", "merge_plan", "portal_sync")
    } <= keys

    checks = {
        (spec.asset_key.to_user_string(), spec.name): spec.blocking
        for checks_def in repo.asset_checks_defs_by_key.values()
        for spec in checks_def.check_specs
    }
    assert checks[(f"{GROUP}/upstream_record", "upstream_reachable")] is True
    assert checks[(f"{GROUP}/portal_record", "identity_bound")] is True
    assert checks[(f"{GROUP}/merge_plan", "cold_start_noop")] is True


def test_dry_run_of_one_dataset_with_fake_services() -> None:
    server = FakeServer(views={"y6fv-k6p7": fixture("socrata/y6fv-k6p7.json")})
    server.records[RECORD_ID] = copy.deepcopy(fixture(f"portal/{RECORD_ID}.json"))
    fake_store = FakeStore()

    class FakeServices(Services):
        @contextmanager
        def store(self) -> Generator[StateStore]:
            yield fake_store

        @contextmanager
        def http(self) -> Generator[httpx.Client]:
            with server.client() as client:
                yield client

    defs = build_definitions(
        CONFIG,
        settings=Settings(dry_run=True),
        services=FakeServices(database_url="unused", portal_api_key="unused"),
    )
    chain = ("upstream_record", "portal_record", "merge_plan", "portal_sync")
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process(
        asset_selection=[dg.AssetKey([GROUP, name]) for name in chain]
    )
    assert result.success
    evaluations = {e.check_name: e.passed for e in result.get_asset_check_evaluations()}
    assert evaluations == {
        "upstream_reachable": True,
        "identity_bound": True,
        "cold_start_noop": True,
    }
    assert server.writes == []  # a dry run writes nothing to the portal
    [(slug, plan, dry_run)] = fake_store.decisions
    assert (slug, plan.mode.value, dry_run) == ("dcla-programs-funding", "cold_start", True)
