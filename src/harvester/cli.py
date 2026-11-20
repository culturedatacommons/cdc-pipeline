"""Command line for the GitHub workflows and for operating the pipeline by hand.

    harvester datasets [--kind sources|derived] [--only SLUG]
                                       slugs for the workflow's matrices, as JSON:
                                       mirrors and inputs (default), or derived
    harvester check-config             validate datasets.yml, and warn about
                                       unlicensed derived entries
    harvester preview                  read-only plan of the next run, as Markdown
    harvester issues dataset --slug SLUG --outcome OUTCOME --run-url URL
    harvester issues sync              issues for conflicts and removed sources
    harvester maintain                 monthly cleanup
    harvester seed report [--output PATH]     draft migration/seed-decisions.yml
    harvester reset-snapshot SLUG --yes       forget a dataset's upstream history
    harvester find-source URL                 portal records with this Source URL
    harvester retire-duplicates [--apply]     check, then soft-delete, the May duplicates

Credentials come from the environment, and each command uses the least it needs.
`preview`, `issues sync`, and `seed report` read with DATABASE_URL_READONLY. `maintain`
and `reset-snapshot` use DATABASE_URL. Only `retire-duplicates --apply` writes to the
portal, and only by soft-deleting the duplicates listed in migration/duplicates.yml.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import httpx
import psycopg

from harvester import issues, maintenance, preview, retire, seed
from harvester.config import (
    DerivedEntry,
    MirrorEntry,
    SocrataSource,
    load_default_config,
)
from harvester.identity import source_url_of
from harvester.steps import Run, fetch_upstream, normalizer, read_portal, resource_key_for
from harvester.store.harvest import HarvestStore
from harvester.targets.portaljs import RETIRED_EXTRAS, PortalJS


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="harvester")
    commands = parser.add_subparsers(dest="command", required=True)

    datasets = commands.add_parser("datasets", help="slugs for the harvest matrix, as JSON")
    datasets.add_argument(
        "--kind",
        choices=["sources", "derived"],
        default="sources",
        help="sources: mirrors and inputs, one job each; derived: built after them",
    )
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

    seed_commands = commands.add_parser("seed", help="the one-time seed").add_subparsers(
        dest="seed_command", required=True
    )
    seed_report = seed_commands.add_parser("report", help="draft migration/seed-decisions.yml")
    seed_report.add_argument("--output", help="write here instead of standard output")
    seed_report.add_argument(
        "--force", action="store_true", help="overwrite a file that has reviewed decisions"
    )

    reset = commands.add_parser("reset-snapshot", help="forget a dataset's upstream history")
    reset.add_argument("slug")
    reset.add_argument("--yes", action="store_true", help="really delete")

    find = commands.add_parser("find-source", help="portal records with this Source URL")
    find.add_argument("url")

    retire_cmd = commands.add_parser("retire-duplicates", help="soft-delete the May duplicates")
    retire_cmd.add_argument("--apply", action="store_true", help="delete; otherwise only check")

    args = parser.parse_args(argv)
    if args.command == "datasets":
        return _datasets(args.kind, args.only)
    if args.command == "check-config":
        config = load_default_config()
        print(f"datasets.yml is valid: {len(config.datasets)} entries")
        for entry in config.datasets:
            if isinstance(entry, DerivedEntry) and entry.unlicensed:
                print(
                    f"warning: {entry.slug} has no metadata.license_id;"
                    " it can be built but not published",
                    file=sys.stderr,
                )
        return 0
    if args.command == "preview":
        return _preview()
    if args.command == "issues":
        if args.issues_command == "dataset":
            return _dataset_result(args.slug, args.outcome, args.run_url)
        return _sync_issues()
    if args.command == "seed":
        return _seed_report(args.output, force=args.force)
    if args.command == "reset-snapshot":
        return _reset_snapshot(args.slug, yes=args.yes)
    if args.command == "find-source":
        return _find_source(args.url)
    if args.command == "retire-duplicates":
        return _retire_duplicates(apply=args.apply)
    return _maintain()


def _datasets(kind: str, only: str) -> int:
    """With `--only`, a slug of the other kind gives `[]`, and that list's job is skipped.
    A slug that isn't in datasets.yml at all is an error."""
    config = load_default_config()
    derived = kind == "derived"
    slugs = [e.slug for e in config.datasets if isinstance(e, DerivedEntry) == derived]
    if only:
        if only not in {e.slug for e in config.datasets}:
            print(f"{only!r} is not a dataset in datasets.yml", file=sys.stderr)
            return 2
        slugs = [only] if only in slugs else []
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


def _seed_report(output: str | None, *, force: bool) -> int:
    config = load_default_config()
    if output and not force and seed.has_reviewed_decisions(Path(output)):
        print(
            f"{output} already has reviewed decisions (take_upstream or add); regenerating\n"
            "would reset them all to keep. Use --force if that's intended.",
            file=sys.stderr,
        )
        return 1
    duplicates = seed.load_duplicates()
    report: dict[str, seed.DatasetSeed] = {}
    with (
        httpx.Client(follow_redirects=True, timeout=30) as http,
        psycopg.connect(_env("DATABASE_URL_READONLY"), connect_timeout=15) as conn,
    ):
        store = preview.ReadOnlyStore(HarvestStore(conn))
        # The key, if set, lets private records be read. The report never writes.
        portal = PortalJS.from_config(
            http, config.target, api_key=_optional("PORTALJS_CLOUD_API_KEY"), dry_run=True
        )
        for entry in config.datasets:
            if not isinstance(entry, MirrorEntry) or not entry.portal.id:
                continue
            if store.latest_snapshot(entry.slug) is not None:
                print(
                    f"{entry.slug}: already has a snapshot; not part of the seed", file=sys.stderr
                )
                continue
            run = Run(config, entry, run_id="seed-report", dry_run=True)
            upstream = fetch_upstream(
                run, http=http, store=store, app_token=_optional("SOURCE_API_KEY")
            )
            state = read_portal(run, portal=portal, store=store)
            if upstream.theirs is None or state.ours is None:
                print(
                    f"{entry.slug}: source or portal record unavailable; skipped", file=sys.stderr
                )
                continue
            duplicate = duplicates.get(entry.slug)
            duplicate_raw = portal.get(duplicate.id) if duplicate else None
            report[entry.slug] = seed.report_entry(
                ours=state.ours,
                theirs=upstream.theirs,
                duplicate=normalizer(config, entry)(duplicate_raw) if duplicate_raw else None,
                pinned=config.pinned_fields(entry),
                retired_extras=RETIRED_EXTRAS,
            )
    text = seed.render(report)
    if output:
        Path(output).write_text(text)
        print(f"wrote {output}: {len(report)} datasets", file=sys.stderr)
    else:
        print(text, end="")
    return 0


def _reset_snapshot(slug: str, *, yes: bool) -> int:
    load_default_config().entry(slug)  # a typo'd slug fails here, not silently
    if not yes:
        print(f"Would delete all upstream snapshots for {slug}; its next run would then adopt")
        print("the portal as it is. Run again with --yes to do it.")
        return 1
    with psycopg.connect(_env("DATABASE_URL"), connect_timeout=15) as conn, conn.transaction():
        deleted = HarvestStore(conn).delete_snapshots(slug)
    print(f"deleted {deleted} snapshots for {slug}")
    return 0


def _find_source(url: str) -> int:
    config = load_default_config()
    wanted = url.rstrip("/")
    if not _optional("PORTALJS_CLOUD_API_KEY"):
        print("No PORTALJS_CLOUD_API_KEY set: private records aren't searched.", file=sys.stderr)
    with httpx.Client(follow_redirects=True, timeout=30) as http:
        portal = PortalJS.from_config(
            http, config.target, api_key=_optional("PORTALJS_CLOUD_API_KEY")
        )
        matches = [r for r in portal.org_records() if source_url_of(r) == wanted]
    for record in matches:
        private = " (private)" if record.get("private") else ""
        print(f"{record['name']}  {record['id']}{private}")
    if not matches:
        print(f"no record in {config.target.org} has the Source URL {wanted}")
    return 0 if matches else 1


def _retire_duplicates(*, apply: bool) -> int:
    config = load_default_config()
    # Required even to check: only an authorized key can see a soft-deleted record, and
    # telling "already retired" from "missing" depends on it.
    api_key = _env("PORTALJS_CLOUD_API_KEY")
    duplicates = seed.load_duplicates()
    entries: dict[str, tuple[MirrorEntry, str]] = {}  # entry, canonical record id
    for slug in duplicates:  # every entry is validated before anything is deleted
        entry = config.entry(slug) if slug in {e.slug for e in config.datasets} else None
        if not isinstance(entry, MirrorEntry) or not entry.portal.id:
            raise SystemExit(f"{slug} in duplicates.yml isn't a bound mirror in datasets.yml")
        entries[slug] = (entry, entry.portal.id)

    with httpx.Client(follow_redirects=True, timeout=30) as http:
        portal = PortalJS.from_config(http, config.target, api_key=api_key, dry_run=not apply)
        checks: list[tuple[seed.Duplicate, retire.RetireCheck]] = []
        for slug, duplicate in duplicates.items():
            entry, canonical_id = entries[slug]
            source = entry.source
            check = retire.check_duplicate(
                slug,
                expected_name=duplicate.name,
                expected_source_url=source.source_url
                if isinstance(source, SocrataSource)
                else None,
                duplicate=portal.get(duplicate.id, include_deleted=True),
                canonical=portal.get(canonical_id),
                resource_key=resource_key_for(entry),
            )
            checks.append((duplicate, check))

        # Only after every check: safe duplicates are deleted, refused ones are reported.
        for duplicate, check in checks:
            if check.already_retired:
                print(f"retired  {duplicate.name}: already soft-deleted; nothing to do")
            elif not check.safe:
                print(f"REFUSED  {duplicate.name}: " + "; ".join(check.problems))
            elif apply:
                portal.delete(duplicate.id)
                print(f"deleted  {duplicate.name} (soft delete; a sysadmin can restore it)")
            else:
                print(f"ok       {duplicate.name}: would be soft-deleted with --apply")
    return 0 if all(check.safe or check.already_retired for _, check in checks) else 1


def _optional(name: str) -> str | None:
    return os.environ.get(name) or None


def _github(client: httpx.Client) -> issues.GitHub:
    return issues.GitHub(client, repo=_env("GITHUB_REPOSITORY"), token=_env("GITHUB_TOKEN"))


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"{name} is not set")
    return value


if __name__ == "__main__":
    raise SystemExit(main())
