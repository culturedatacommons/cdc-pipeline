"""Command line for the GitHub workflows and for operating the pipeline by hand.

    harvester datasets [--only SLUG]   mirrored slugs as JSON, for the workflow's matrix
    harvester check-config             validate datasets.yml
    harvester preview                  read-only plan of the next run, as Markdown
    harvester issues dataset --slug SLUG --outcome OUTCOME --run-url URL
    harvester issues sync              issues for conflicts and removed sources
    harvester maintain                 monthly cleanup

Credentials come from the environment, and each command uses the least it needs:
`preview` and `issues sync` read with DATABASE_URL_READONLY; only `maintain` uses
DATABASE_URL. Nothing here writes to the portal.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from datetime import UTC, datetime

import httpx
import psycopg

from harvester import issues, maintenance, preview
from harvester.config import MirrorEntry, load_default_config
from harvester.store.harvest import HarvestStore
from harvester.targets.portaljs import PortalJS


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="harvester")
    commands = parser.add_subparsers(dest="command", required=True)

    datasets = commands.add_parser("datasets", help="mirrored slugs as JSON")
    datasets.add_argument("--only", default="", help="a single slug; blank means all")
    commands.add_parser("check-config", help="validate datasets.yml")
    commands.add_parser("preview", help="read-only plan of the next run, as Markdown")

    issue_commands = commands.add_parser("issues", help="sync GitHub issues").add_subparsers(
        dest="issues_command", required=True
    )
    dataset_result = issue_commands.add_parser("dataset", help="open or close a failure issue")
    dataset_result.add_argument("--slug", required=True)
    dataset_result.add_argument("--outcome", required=True, help="the run step's outcome")
    dataset_result.add_argument("--run-url", required=True)
    issue_commands.add_parser("sync", help="issues for conflicts and removed sources")

    commands.add_parser("maintain", help="monthly cleanup")

    args = parser.parse_args(argv)
    if args.command == "datasets":
        return _datasets(args.only)
    if args.command == "check-config":
        config = load_default_config()
        print(f"datasets.yml is valid: {len(config.datasets)} entries")
        return 0
    if args.command == "preview":
        return _preview()
    if args.command == "issues":
        if args.issues_command == "dataset":
            return _dataset_result(args.slug, args.outcome, args.run_url)
        return _sync_issues()
    return _maintain()


def _datasets(only: str) -> int:
    slugs = [e.slug for e in load_default_config().datasets if isinstance(e, MirrorEntry)]
    if only:
        if only not in slugs:
            print(f"{only!r} is not a mirrored dataset in datasets.yml", file=sys.stderr)
            return 2
        slugs = [only]
    print(json.dumps(slugs))
    return 0


def _preview() -> int:
    config = load_default_config()
    with (
        httpx.Client(follow_redirects=True, timeout=30) as http,
        psycopg.connect(_env("DATABASE_URL_READONLY"), connect_timeout=15) as conn,
    ):
        # No API key: the portal is read like any visitor would, and can't be written.
        portal = PortalJS.from_config(http, config.target, api_key=None, dry_run=True)
        rows = preview.preview(
            config,
            http=http,
            portal=portal,
            store=preview.ReadOnlyStore(HarvestStore(conn)),
            app_token=os.environ.get("SOURCE_API_KEY") or None,
        )
    print(preview.markdown(rows), end="")
    return 0


def _dataset_result(slug: str, outcome: str, run_url: str) -> int:
    if outcome not in ("success", "failure"):
        return 0  # skipped or cancelled: says nothing about the dataset
    desired = (
        [issues.failure_issue(slug, run_url, datetime.now(UTC))] if outcome == "failure" else []
    )
    with httpx.Client(timeout=30) as client:
        github = _github(client)
        github.ensure_label(issues.FAILURE)
        github.apply(
            issues.plan_sync(desired, github.open_issues(issues.FAILURE), f"failure:{slug}")
        )
    return 0


def _sync_issues() -> int:
    with psycopg.connect(_env("DATABASE_URL_READONLY"), connect_timeout=15) as conn:
        store = HarvestStore(conn)
        desired = {
            issues.CONFLICT: issues.conflict_issues(store.open_conflicts()),
            issues.STALE: issues.stale_issues(store.all_source_statuses(), store.now()),
        }
    prefixes = {issues.CONFLICT: "conflict:", issues.STALE: "stale:"}
    with httpx.Client(timeout=30) as client:
        github = _github(client)
        for kind, wanted in desired.items():
            github.ensure_label(kind)
            github.apply(issues.plan_sync(wanted, github.open_issues(kind), prefixes[kind]))
    return 0


def _maintain() -> int:
    with psycopg.connect(_env("DATABASE_URL"), connect_timeout=15) as conn, conn.transaction():
        cleared = maintenance.clear_old_payloads(conn)
        now = HarvestStore(conn).now()
    deleted = maintenance.delete_old_runs(now)
    print(f"cleared {cleared} old raw responses; deleted {deleted} old Dagster runs")
    return 0


def _github(client: httpx.Client) -> issues.GitHub:
    return issues.GitHub(client, repo=_env("GITHUB_REPOSITORY"), token=_env("GITHUB_TOKEN"))


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"{name} is not set")
    return value


if __name__ == "__main__":
    raise SystemExit(main())
