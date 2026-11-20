"""The assets for one derived dataset (design §4.4, §17).

    <input>/table ──┐
    <input>/table ──┴──► <slug>/build ──► <slug>/publish

The build reads each input's current table from the store, so it can run on its own once
the inputs have been loaded. Building writes only to the private `harvest-data` bucket,
so it runs in dry runs too. Publishing writes to the portal, so a dry run only plans it,
and an entry without a license has no publish asset at all.
Thin wrappers around `harvester.data.build.build` and `harvester.publish.publish`.
"""

# No `from __future__ import annotations`: Dagster reads annotations as real types.
from pathlib import Path

import dagster as dg

from harvester.config import Config, DerivedEntry, group_name
from harvester.data.build import Build, build
from harvester.publish import PublishResult, publish, transform_url
from harvester.steps import Run

from .resources import Services, Settings

REPO = Path(__file__).resolve().parents[3]


def derived_definitions(config: Config, entry: DerivedEntry) -> list[dg.AssetsDefinition]:
    group = group_name(entry.slug)

    @dg.asset(
        key=[group, "build"],
        group_name=group,
        tags={"harvest/kind": "derived"},
        kinds={"duckdb", "parquet"},
        deps=[dg.AssetKey([group_name(slug), "table"]) for slug in entry.inputs],
    )
    def build_asset(context: dg.AssetExecutionContext, services: Services) -> Build:
        """The transform's output, checked and archived. Skipped when nothing changed."""
        with services.duckdb() as con, services.store() as store:
            result = build(
                entry,
                store=store,
                con=con,
                root=services.data_url,
                repo=REPO,
                run_id=context.run.run_id,
            )
        context.add_output_metadata(
            {
                "status": result.status,
                "skipped": result.skipped,
                "rows": result.row_count or 0,
                "fingerprint": result.fingerprint[:12],
                "checks": "\n".join(
                    f"{'pass' if c.passed else 'FAIL'} {c.name}: {c.detail}" for c in result.checks
                ),
            }
        )
        # Raised only now, after the store committed the failed build's record.
        if result.failures:
            details = "; ".join(f"{c.name}: {c.detail}" for c in result.failures)
            raise dg.Failure(f"{entry.slug}: build failed, nothing published. {details}")
        return result

    @dg.asset(
        key=[group, "publish"],
        group_name=group,
        tags={"harvest/kind": "derived"},
        kinds={"ckan"},
        ins={"built": dg.AssetIn([group, "build"])},
    )
    def publish_asset(
        context: dg.AssetExecutionContext, settings: Settings, services: Services, built: Build
    ) -> PublishResult:
        """The build on the portal: files uploaded if it's new, metadata merged."""
        run = Run(
            config,
            entry,
            context.run.run_id,
            dry_run=settings.dry_run,
            allow_cold_start=settings.allow_cold_start,
        )
        with services.http() as http, services.duckdb() as con:
            result = publish(
                run,
                built,
                portal=services.portal(http, config.target, settings),
                open_store=services.store,
                con=con,
                transform=transform_url(entry),
            )
        context.add_output_metadata(
            {
                "record_id": result.record_id or "",
                "created": result.created,
                "uploads": ", ".join(result.uploads) or "none",
                "action": result.sync.action.value,
            }
        )
        return result

    # An entry without a license is built, so its checks run daily, but has no publish
    # asset until CAPI chooses one (§14.13). Otherwise every daily run would fail on it.
    return [build_asset] if entry.unlicensed else [build_asset, publish_asset]
