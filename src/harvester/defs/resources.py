"""Dagster resources: run settings, and the connections the steps use."""

from __future__ import annotations

import os
from collections.abc import Generator
from contextlib import contextmanager

import dagster as dg
import httpx
import psycopg

from harvester.config import Target
from harvester.steps import StateStore
from harvester.store.harvest import HarvestStore
from harvester.targets.portaljs import PortalJS


# Dagster's docs subclass ConfigurableResource without a type argument; pyright's strict
# mode wants one, and the right value is internal to Dagster.
class Settings(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]
    """How this run behaves. Set with Dagster run config, not environment variables, so the
    same settings work from GitHub Actions or a hosted Dagster."""

    # Writes nothing to the portal while true. On by default until the existing records
    # have been seeded; turning it off is a deliberate config change.
    dry_run: bool = True
    # See `harvester.steps.Run.allow_cold_start`.
    allow_cold_start: bool = False
    # Restricts portal writes to private `zz-test-` records.
    test_mode: bool = False
    # Apply the reviewed decisions in migration/seed-decisions.yml to the records listed
    # there, instead of a cold start. Used once, for records that predate the pipeline.
    seed: bool = False


class Services(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]
    """Connections to the database, the sources, and the portal. `harvester.defs` fills
    the credentials from the environment (DATABASE_URL, PORTALJS_CLOUD_API_KEY); the optional
    SOURCE_API_KEY is read when needed."""

    database_url: str
    portal_api_key: str

    @contextmanager
    def store(self) -> Generator[StateStore]:
        """A store inside one transaction, committed when the block exits cleanly."""
        with (
            psycopg.connect(self.database_url, connect_timeout=15) as conn,
            conn.transaction(),
        ):
            yield HarvestStore(conn)

    @contextmanager
    def http(self) -> Generator[httpx.Client]:
        # Sources sometimes move a dataset and redirect; without following, a moved dataset
        # would fail every day without ever being marked stale.
        with httpx.Client(follow_redirects=True, timeout=30) as client:
            yield client

    def portal(self, client: httpx.Client, target: Target, settings: Settings) -> PortalJS:
        return PortalJS.from_config(
            client,
            target,
            api_key=self.portal_api_key,
            test_mode=settings.test_mode,
            dry_run=settings.dry_run,
        )

    def source_app_token(self) -> str | None:
        return os.environ.get("SOURCE_API_KEY") or None
