"""The asset chain for one mirrored dataset, generated from its `datasets.yml` entry.

    upstream_record ──┐
                      ├──► merge_plan ──► portal_sync ──► portal_files
    portal_record ────┘

Each dataset gets its own copy, grouped under its slug. The lineage graph shows each
dataset separately, and each can be run and re-run on its own. Each asset is a thin
wrapper around a function in `harvester.steps`.

Blocking checks stop the chain before anything is planned or written:
`upstream_reachable` (the source answered), `identity_bound` (the right portal record
was found), and `cold_start_noop` (a first run changes nothing).
"""

# No `from __future__ import annotations` in this module: Dagster reads each parameter's
# annotation as a real type to wire up context, resources, and inputs, and that import
# turns every annotation into a string.
import dagster as dg

from harvester.config import Config, MirrorEntry, group_name
from harvester.identity import Bound, Create, Fail
from harvester.merge.plan import Mode, Plan
from harvester.mirror_files import CopyAction, FileCopy, copy_files
from harvester.seed import load_seed_decisions
from harvester.steps import (
    PortalState,
    Run,
    SyncResult,
    Upstream,
    fetch_upstream,
    plan_sync,
    read_portal,
    sync,
)

from .resources import Services, Settings


def mirror_definitions(
    config: Config, entry: MirrorEntry
) -> tuple[list[dg.AssetsDefinition], list[dg.AssetChecksDefinition]]:
    group = group_name(entry.slug)
    tags = {"harvest/kind": "mirror"}
    kinds = {entry.source.type}

    def run_for(context: dg.AssetExecutionContext, settings: Settings) -> Run:
        return Run(
            config=config,
            entry=entry,
            run_id=context.run.run_id,
            dry_run=settings.dry_run,
            allow_cold_start=settings.allow_cold_start,
        )

    @dg.asset(key=[group, "upstream_record"], group_name=group, tags=tags, kinds=kinds)
    def upstream_record(
        context: dg.AssetExecutionContext, settings: Settings, services: Services
    ) -> Upstream:
        """What the source says now ("theirs"), normalized."""
        with services.http() as http, services.store() as store:
            upstream = fetch_upstream(
                run_for(context, settings),
                http=http,
                store=store,
                app_token=services.source_app_token(),
            )
        context.add_output_metadata(
            {"http_status": upstream.status or 0, "stale_due": upstream.stale_due}
        )
        return upstream

    @dg.asset(key=[group, "portal_record"], group_name=group, tags=tags, kinds={"ckan"})
    def portal_record(
        context: dg.AssetExecutionContext, settings: Settings, services: Services
    ) -> PortalState:
        """The portal record this dataset writes to, and what it holds now ("ours")."""
        with services.http() as http, services.store() as store:
            portal = services.portal(http, config.target, settings)
            state = read_portal(run_for(context, settings), portal=portal, store=store)
        identity = state.identity
        context.add_output_metadata(
            {
                "identity": type(identity).__name__,
                "record_id": identity.record_id if isinstance(identity, Bound) else "",
            }
        )
        return state

    @dg.asset(
        key=[group, "merge_plan"],
        group_name=group,
        tags=tags,
        ins={
            "upstream": dg.AssetIn([group, "upstream_record"]),
            "portal_state": dg.AssetIn([group, "portal_record"]),
        },
    )
    def merge_plan(
        context: dg.AssetExecutionContext,
        settings: Settings,
        services: Services,
        upstream: Upstream,
        portal_state: PortalState,
    ) -> Plan:
        """The three-way merge's decisions, each recorded in harvest.merge_decision."""
        with services.store() as store:
            seed = load_seed_decisions(config).get(entry.slug) if settings.seed else None
            plan = plan_sync(
                run_for(context, settings), upstream, portal_state, store=store, seed=seed
            )
        context.add_output_metadata(
            {
                "mode": plan.mode.value,
                "changes": sorted(plan.changes),
                "conflicts": [d.field for d in plan.conflicts],
                "dry_run": settings.dry_run,
            }
        )
        return plan

    @dg.asset(
        key=[group, "portal_sync"],
        group_name=group,
        tags=tags,
        kinds={"ckan"},
        ins={
            "upstream": dg.AssetIn([group, "upstream_record"]),
            "portal_state": dg.AssetIn([group, "portal_record"]),
            "plan": dg.AssetIn([group, "merge_plan"]),
        },
    )
    def portal_sync(
        context: dg.AssetExecutionContext,
        settings: Settings,
        services: Services,
        upstream: Upstream,
        portal_state: PortalState,
        plan: Plan,
    ) -> SyncResult:
        """Write the plan to the portal, then advance the snapshot."""
        with services.http() as http, services.store() as store:
            portal = services.portal(http, config.target, settings)
            result = sync(
                run_for(context, settings),
                upstream,
                portal_state,
                plan,
                portal=portal,
                store=store,
            )
        context.add_output_metadata(
            {
                "action": result.action.value,
                "fields_sent": sorted(result.payload or {}),
                "snapshot_advanced": result.snapshot_advanced,
            }
        )
        return result

    @dg.asset(
        key=[group, "portal_files"],
        group_name=group,
        tags=tags,
        kinds={"ckan"},
        ins={"upstream": dg.AssetIn([group, "upstream_record"])},
        deps=[portal_sync],
    )
    def portal_files(
        context: dg.AssetExecutionContext,
        settings: Settings,
        services: Services,
        upstream: Upstream,
    ) -> list[FileCopy]:
        """The portal's copies of upstream's files, uploaded when they change."""
        with services.http() as http, services.store() as store:
            portal = services.portal(http, config.target, settings)
            copies = copy_files(
                run_for(context, settings),
                upstream,
                http=http,
                portal=portal,
                store=store,
                app_token=services.source_app_token(),
            )
        context.add_output_metadata({c.key: f"{c.action.value} {c.detail}".strip() for c in copies})
        # Raised after the store commits, so the copies that did upload stay recorded.
        failed = [f"{c.key}: {c.detail}" for c in copies if c.action is CopyAction.FAILED]
        if failed:
            raise dg.Failure("Some files weren't copied:\n" + "\n".join(failed))
        return copies

    @dg.asset_check(asset=upstream_record, name="upstream_reachable", blocking=True)
    def upstream_reachable(upstream_record: Upstream) -> dg.AssetCheckResult:
        return dg.AssetCheckResult(
            passed=upstream_record.theirs is not None,
            metadata={
                "http_status": upstream_record.status or 0,
                "error": upstream_record.error or "",
            },
        )

    @dg.asset_check(asset=portal_record, name="identity_bound", blocking=True)
    def identity_bound(portal_record: PortalState) -> dg.AssetCheckResult:
        identity = portal_record.identity
        description = (
            identity.reason
            if isinstance(identity, Fail)
            else f"will create {identity.name}"
            if isinstance(identity, Create)
            else f"bound to {identity.record_id}"
        )
        return dg.AssetCheckResult(passed=not isinstance(identity, Fail), description=description)

    @dg.asset_check(asset=merge_plan, name="cold_start_noop", blocking=True)
    def cold_start_noop(merge_plan: Plan) -> dg.AssetCheckResult:
        """A first run against an existing record must change nothing."""
        passed = merge_plan.mode is not Mode.COLD_START or merge_plan.is_empty
        return dg.AssetCheckResult(passed=passed, metadata={"mode": merge_plan.mode.value})

    return (
        [upstream_record, portal_record, merge_plan, portal_sync, portal_files],
        [upstream_reachable, identity_bound, cold_start_noop],
    )
