"""A read-only dry run, for pull requests.

Runs the real sync steps with a store whose writes do nothing, read-only database
credentials, and no portal API key. It reports what the next run would change without
being able to change anything. It's safe to run on code that hasn't been reviewed yet.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import httpx

from harvester.config import Config, MirrorEntry
from harvester.data.build import Publication
from harvester.merge.normalize import Record
from harvester.merge.plan import Plan
from harvester.staleness import SourceStatus
from harvester.steps import Run, fetch_upstream, plan_sync, read_portal
from harvester.store.harvest import HarvestStore
from harvester.targets.portaljs import PortalJS


class ReadOnlyStore:
    """Reads from the real store and drops every write."""

    def __init__(self, store: HarvestStore) -> None:
        self._store = store

    def binding(self, slug: str) -> str | None:
        return self._store.binding(slug)

    def latest_snapshot(self, slug: str) -> Record | None:
        return self._store.latest_snapshot(slug)

    def source_status(self, slug: str) -> SourceStatus | None:
        return self._store.source_status(slug)

    def current_publication(self, slug: str) -> Publication | None:
        return self._store.current_publication(slug)

    def now(self) -> Any:
        return self._store.now()

    def bind(self, slug: str, record_id: str, run_id: str) -> None:
        pass

    def record_fetch(
        self,
        slug: str,
        run_id: str,
        *,
        http_status: int | None,
        duration_ms: int | None,
        payload: Mapping[str, Any] | None,
        error: str | None = None,
    ) -> None:
        pass

    def advance_snapshot(self, slug: str, run_id: str, theirs: Record) -> bool:
        return False

    def record_decisions(self, slug: str, run_id: str, plan: Plan, *, dry_run: bool) -> int:
        return 0

    def save_source_status(self, slug: str, status: SourceStatus) -> None:
        pass


@dataclass(frozen=True)
class PreviewRow:
    slug: str
    mode: str = ""
    changes: tuple[str, ...] = ()
    conflicts: tuple[str, ...] = ()
    problem: str = ""


def preview(
    config: Config,
    *,
    http: httpx.Client,
    portal: PortalJS,
    store: ReadOnlyStore,
    app_token: str | None = None,
) -> list[PreviewRow]:
    rows: list[PreviewRow] = []
    for entry in config.datasets:
        if not isinstance(entry, MirrorEntry):
            continue
        run = Run(config, entry, run_id="preview", dry_run=True)
        try:
            upstream = fetch_upstream(run, http=http, store=store, app_token=app_token)
            if upstream.theirs is None:
                rows.append(
                    PreviewRow(
                        entry.slug, problem=f"source answered {upstream.status or upstream.error}"
                    )
                )
                continue
            state = read_portal(run, portal=portal, store=store)
            plan = plan_sync(run, upstream, state, store=store)
        except Exception as failure:  # one dataset's problem shouldn't hide the others
            rows.append(PreviewRow(entry.slug, problem=f"{type(failure).__name__}: {failure}"))
            continue
        rows.append(
            PreviewRow(
                entry.slug,
                mode=plan.mode.value,
                changes=tuple(sorted(plan.changes)),
                conflicts=tuple(d.field for d in plan.conflicts),
            )
        )
    return rows


def markdown(rows: Sequence[PreviewRow]) -> str:
    lines = [
        "### What the next harvest would change",
        "",
        "| Dataset | Mode | Would change | Conflicts |",
        "|---|---|---|---|",
    ]
    for row in rows:
        if row.problem:
            lines.append(f"| `{row.slug}` | ⚠️ | {row.problem} | |")
        else:
            changes = ", ".join(f"`{c}`" for c in row.changes) or "nothing"
            conflicts = ", ".join(f"`{c}`" for c in row.conflicts)
            lines.append(f"| `{row.slug}` | {row.mode} | {changes} | {conflicts} |")
    lines += ["", "This check reads only; it can't write to the portal or the database."]
    return "\n".join(lines) + "\n"
