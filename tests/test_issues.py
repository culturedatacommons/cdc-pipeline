from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from harvester.issues import (
    CONFLICT,
    FAILURE,
    Close,
    Create,
    GitHub,
    OpenIssue,
    Update,
    conflict_issues,
    failure_issue,
    plan_sync,
    stale_issues,
)
from harvester.staleness import SourceStatus

NOW = datetime(2026, 11, 19, tzinfo=UTC)
URL = "https://github.com/o/r/actions/runs/1"


def opened(issue: Any, number: int) -> OpenIssue:
    return OpenIssue(number, issue.key, issue.title, issue.full_body())


def test_sync_creates_updates_and_closes() -> None:
    a = failure_issue("a", URL, NOW)
    b = failure_issue("b", URL, NOW)
    stale_b = OpenIssue(2, b.key, b.title, "old body")
    gone = OpenIssue(3, "failure:c", "Harvest failed: c", "")
    actions = plan_sync([a, b], [stale_b, gone], "failure:")
    assert actions == [Create(a), Update(2, b), Close(3, actions[2].comment)]  # type: ignore[union-attr]


def test_sync_is_idempotent() -> None:
    a = failure_issue("a", URL, NOW)
    assert plan_sync([a], [opened(a, 1)], "failure:") == []


def test_exact_scope_never_touches_a_slug_sharing_the_prefix() -> None:
    """A run for parks-permit-areas must not close parks-permit-areas-map's issue."""
    other = failure_issue("parks-permit-areas-map", URL, NOW)
    assert plan_sync([], [opened(other, 7)], "failure:parks-permit-areas") == []


def test_conflict_issue_quotes_all_three_values() -> None:
    [issue] = conflict_issues(
        [{"slug": "s", "field": "notes", "base": "old", "ours": "curated", "theirs": "new"}]
    )
    assert issue.key == "conflict:s:notes"
    assert issue.kind is CONFLICT
    assert all(value in issue.body for value in ("old", "curated", "new"))
    assert "<!-- harvest-key: conflict:s:notes -->" in issue.full_body()


def test_stale_issue_only_after_fourteen_days() -> None:
    def status(days: int) -> SourceStatus:
        return SourceStatus(404, NOW, NOW - timedelta(days=days), None)

    issues = stale_issues(
        {"recent": status(13), "gone": status(14), "fine": SourceStatus(200, NOW, None, None)}, NOW
    )
    assert [i.key for i in issues] == ["stale:gone"]


def test_github_client_reads_keys_and_applies_actions() -> None:
    calls: list[tuple[str, str, Any]] = []
    existing = failure_issue("a", URL, NOW)

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        calls.append((request.method, request.url.path, body))
        if request.method == "GET":
            return httpx.Response(
                200,
                json=[
                    {"number": 1, "title": existing.title, "body": existing.full_body()},
                    {"number": 2, "title": "unrelated", "body": "no key here"},
                ],
            )
        if request.url.path.endswith("/labels"):
            return httpx.Response(422, json={"message": "already exists"})
        return httpx.Response(201, json={})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        github = GitHub(client, repo="o/r", token="t")
        github.ensure_label(FAILURE)
        [found] = github.open_issues(FAILURE)
        assert (found.number, found.key) == (1, "failure:a")
        github.apply([Close(1, "Resolved.")])

    assert calls[-2] == ("POST", "/repos/o/r/issues/1/comments", {"body": "Resolved."})
    assert calls[-1] == ("PATCH", "/repos/o/r/issues/1", {"state": "closed"})
