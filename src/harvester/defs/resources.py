"""Dagster resources: run settings, and the connections the steps use."""

from __future__ import annotations

import os
from collections.abc import Generator
from contextlib import contextmanager
from datetime import datetime
from typing import Protocol

import dagster as dg
import duckdb
import httpx
import psycopg

from harvester.config import Target
from harvester.data.build import BuildStore
from harvester.data.tables import TableStore, connect
from harvester.publish import PublishStore
from harvester.store.harvest import HarvestStore
from harvester.targets.portaljs import PortalJS


class Store(PublishStore, TableStore, BuildStore, Protocol):
    """Everything the assets ask of the store: `HarvestStore`, or a fake in tests."""

    def now(self) -> datetime: ...


# Names of the S3 settings for the `harvest-data` bucket, read only by assets that store
# data, so mirror runs don't need them.
S3_ENV = ("HARVEST_S3_ENDPOINT", "HARVEST_S3_REGION", "HARVEST_S3_KEY_ID", "HARVEST_S3_SECRET")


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
    """Connections to the database, the sources, the portal, and data storage.
    `harvester.defs` fills the credentials from the environment (DATABASE_URL,
    PORTALJS_CLOUD_API_KEY). The rest are read only when an asset needs them:
    SOURCE_API_KEY (optional), AIRTABLE_TOKEN, and the `S3_ENV` settings."""

    database_url: str
    portal_api_key: str
    # Where input tables are stored. Tests point it at a local folder.
    data_url: str = "s3://harvest-data"

    @contextmanager
    def store(self) -> Generator[Store]:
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

    def airtable_token(self) -> str:
        return _required("AIRTABLE_TOKEN")

    @contextmanager
    def duckdb(self) -> Generator[duckdb.DuckDBPyConnection]:
        """DuckDB, with credentials for `data_url` when it's object storage."""
        if self.data_url.startswith("s3://"):
            endpoint, region, key_id, secret = (_required(name) for name in S3_ENV)
            con = connect(endpoint=endpoint, region=region, key_id=key_id, secret=secret)
        else:
            con = connect()
        try:
            yield con
        finally:
            con.close()


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} isn't set")
    return value
