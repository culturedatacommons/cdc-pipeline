"""Dagster definitions, generated from datasets.yml.

    DAGSTER_HOME=$PWD/dagster_home uv run dagster asset materialize \\
        -m harvester.defs --select 'group:dcla_programs_funding'

Runs execute in one process: the datasets are small, and it keeps a run's steps on one
machine, which is what a GitHub Actions job is.
"""

from __future__ import annotations

import os
from pathlib import Path

import dagster as dg

from harvester.config import Config, MirrorEntry, load_config

from .mirror import mirror_definitions
from .resources import DEFAULT_CONFIG, Services, Settings


def build_definitions(
    config: Config, *, settings: Settings | None = None, services: Services | None = None
) -> dg.Definitions:
    """One asset chain per mirrored dataset. `settings` and `services` default to the real
    ones, with credentials from the environment; tests pass fakes."""
    assets: list[dg.AssetsDefinition] = []
    checks: list[dg.AssetChecksDefinition] = []
    for entry in config.datasets:
        if isinstance(entry, MirrorEntry):
            entry_assets, entry_checks = mirror_definitions(config, entry)
            assets += entry_assets
            checks += entry_checks
    return dg.Definitions(
        assets=assets,
        asset_checks=checks,
        resources={
            "settings": settings or Settings(),
            "services": services
            or Services(
                database_url=dg.EnvVar("DATABASE_URL"),
                portal_api_key=dg.EnvVar("PORTALJS_CLOUD_API_KEY"),
            ),
        },
        executor=dg.in_process_executor,
    )


defs = build_definitions(load_config(Path(os.environ.get("HARVESTER_CONFIG", DEFAULT_CONFIG))))
