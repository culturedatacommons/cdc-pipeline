"""GitHub issues for what needs a person: conflicts, sources that look removed, and
datasets whose run failed.

Issues are synced to a desired state rather than created per event. Each run works out
which issues should be open, compares that with what is open, and creates, updates, or
closes to match. Running twice changes nothing, and an issue closes on its own once the
problem is gone.

Each issue carries a hidden key in its body (`<!-- harvest-key: ... -->`), so issues are
matched by key, not title: a curator can retitle one without the pipeline opening a
duplicate.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast

import httpx

from harvester.staleness import STALE_AFTER, SourceStatus

KEY_PATTERN = re.compile(r"<!-- harvest-key: (\S+) -->")


@dataclass(frozen=True)
class Kind:
    label: str
    color: str
    description: str


CONFLICT = Kind("harvest-conflict", "d93f0b", "Upstream and a curator changed the same field")
STALE = Kind("harvest-stale", "fbca04", "The source looks removed; the record is kept")
FAILURE = Kind("harvest-failure", "b60205", "A dataset's harvest run failed")
KINDS = (CONFLICT, STALE, FAILURE)


@dataclass(frozen=True)
class Issue:
    """An issue that should be open."""

    key: str
    kind: Kind
    title: str
    body: str

    def full_body(self) -> str:
        return f"{self.body}\n\n<!-- harvest-key: {self.key} -->\n"


@dataclass(frozen=True)
class OpenIssue:
    number: int
    key: str
    title: str
    body: str


@dataclass(frozen=True)
class Create:
    issue: Issue


@dataclass(frozen=True)
class Update:
    number: int
    issue: Issue


@dataclass(frozen=True)
class Close:
    number: int
    comment: str


Action = Create | Update | Close


def plan_sync(
    desired: Sequence[Issue], open_issues: Sequence[OpenIssue], scope: str
) -> list[Action]:
    """Actions that make the open issues in `scope` match `desired`.

    A scope ending in ":" covers every key with that prefix ("conflict:"); any other scope
    is one exact key ("failure:parks-permit-areas"), so it can't also match
    "failure:parks-permit-areas-map". Issues outside the scope are left alone, so a run for
    one dataset never closes another dataset's issue.
    """
    wanted = {issue.key: issue for issue in desired}
    existing = {i.key: i for i in open_issues if _in_scope(i.key, scope)}
    actions: list[Action] = []
    for key, issue in wanted.items():
        current = existing.get(key)
        if current is None:
            actions.append(Create(issue))
        elif (current.title, current.body) != (issue.title, issue.full_body()):
            actions.append(Update(current.number, issue))
    for key, current in existing.items():
        if key not in wanted:
            actions.append(Close(current.number, "Resolved: no longer reported by the pipeline."))
    return actions


def _in_scope(key: str, scope: str) -> bool:
    return key.startswith(scope) if scope.endswith(":") else key == scope


# --- What should be open -----------------------------------------------------------------


def conflict_issues(conflicts: Iterable[Mapping[str, Any]]) -> list[Issue]:
    issues: list[Issue] = []
    for row in conflicts:
        slug, field = row["slug"], row["field"]
        body = "\n".join(
            [
                f"Upstream changed `{field}` on **{slug}**, and so did a curator on the portal. "
                "The curator's value has been kept.",
                "",
                "| | value |",
                "|---|---|",
                f"| Upstream before | {_cell(row['base'])} |",
                f"| On the portal (kept) | {_cell(row['ours'])} |",
                f"| Upstream now | {_cell(row['theirs'])} |",
                "",
                "To resolve, either edit the portal to the value you want, or pin the field in "
                "`datasets.yml` if it should never follow upstream. This issue closes on the "
                "next run after the values agree.",
            ]
        )
        issues.append(
            Issue(f"conflict:{slug}:{field}", CONFLICT, f"Conflict: {slug} / {field}", body)
        )
    return issues


def stale_issues(statuses: Mapping[str, SourceStatus], now: datetime) -> list[Issue]:
    issues: list[Issue] = []
    for slug, status in statuses.items():
        since = status.failing_since
        if since is None or now - since < STALE_AFTER:
            continue
        body = (
            f"The source for **{slug}** has answered HTTP {status.last_status} since "
            f"{since:%Y-%m-%d}, so the dataset has probably been removed upstream.\n\n"
            "The portal record is kept and nothing is deleted. Decide whether to remove the "
            "record, point it at a new source, or leave it. This issue closes on its own if "
            "the source answers again."
        )
        issues.append(Issue(f"stale:{slug}", STALE, f"Removed upstream? {slug}", body))
    return issues


def failure_issue(slug: str, run_url: str, when: datetime) -> Issue:
    body = (
        f"The harvest of **{slug}** failed on {when:%Y-%m-%d}: [run log]({run_url}).\n\n"
        "Nothing was written to the portal for this dataset, and the next run will try again. "
        "This issue closes on its own after a successful run."
    )
    return Issue(f"failure:{slug}", FAILURE, f"Harvest failed: {slug}", body)


def _cell(value: Any) -> str:
    if value is None:
        return "*(empty)*"
    text = value if isinstance(value, str) else json.dumps(value)
    text = text.replace("|", "\\|").replace("\n", " ")
    return f"{text[:300]}…" if len(text) > 300 else text


# --- GitHub ------------------------------------------------------------------------------


class GitHub:
    def __init__(self, client: httpx.Client, *, repo: str, token: str) -> None:
        self._client = client
        self._base = f"https://api.github.com/repos/{repo}"
        self._headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
        }

    def open_issues(self, kind: Kind) -> list[OpenIssue]:
        issues: list[OpenIssue] = []
        page = 1
        while True:
            response = self._request(
                "GET",
                "/issues",
                params={
                    "labels": kind.label,
                    "state": "open",
                    "per_page": "100",
                    "page": str(page),
                },
            )
            batch = cast(list[dict[str, Any]], response.json())
            for item in batch:
                match = KEY_PATTERN.search(item.get("body") or "")
                if match and "pull_request" not in item:
                    issues.append(
                        OpenIssue(item["number"], match.group(1), item["title"], item["body"])
                    )
            if len(batch) < 100:
                return issues
            page += 1

    def ensure_label(self, kind: Kind) -> None:
        response = self._client.post(
            f"{self._base}/labels",
            headers=self._headers,
            json={"name": kind.label, "color": kind.color, "description": kind.description},
        )
        if response.status_code not in (201, 422):  # 422: the label already exists
            response.raise_for_status()

    def apply(self, actions: Iterable[Action]) -> None:
        for action in actions:
            if isinstance(action, Create):
                issue = action.issue
                self._request(
                    "POST",
                    "/issues",
                    json={
                        "title": issue.title,
                        "body": issue.full_body(),
                        "labels": [issue.kind.label],
                    },
                )
            elif isinstance(action, Update):
                self._request(
                    "PATCH",
                    f"/issues/{action.number}",
                    json={"title": action.issue.title, "body": action.issue.full_body()},
                )
            else:
                self._request(
                    "POST", f"/issues/{action.number}/comments", json={"body": action.comment}
                )
                self._request("PATCH", f"/issues/{action.number}", json={"state": "closed"})

    def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        response = self._client.request(
            method, f"{self._base}{path}", headers=self._headers, **kwargs
        )
        response.raise_for_status()
        return response
