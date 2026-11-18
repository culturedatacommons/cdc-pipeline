from __future__ import annotations

from merge_helpers import res

from harvester.merge.normalize import Resource
from harvester.merge.resources import Action, merge_resources
from harvester.merge.three_way import Decision

FIELDS = ("name", "description", "format")


def merge(
    base: dict[str, Resource], ours: dict[str, Resource], theirs: dict[str, Resource]
) -> tuple[dict[str, Resource], dict[str, Action]]:
    result, decisions = merge_resources(base, ours, theirs, FIELDS)
    return result, {d.key: d.action for d in decisions}


def test_membership_table() -> None:
    """Every combination of present and absent in base, ours, and theirs."""
    r = res("u")
    base = {"removed_upstream": r, "removed_by_curator": r, "gone": r}
    ours = {"removed_upstream": r, "added_by_curator": r}
    theirs = {"added_upstream": r, "removed_by_curator": r}
    result, actions = merge(base, ours, theirs)
    assert actions == {
        "removed_upstream": Action.REMOVE,
        "added_by_curator": Action.KEEP,
        "added_upstream": Action.ADD,
        "removed_by_curator": Action.LEAVE_REMOVED,
        "gone": Action.GONE,
    }
    assert set(result) == {"added_by_curator", "added_upstream"}


def test_curated_description_survives_and_url_follows_upstream() -> None:
    base = {"k": res("https://x/a?filename=old.xlsx", "Dictionary")}
    ours = {"k": res("https://x/a?filename=old.xlsx", "Dictionary", "Curated words")}
    theirs = {"k": res("https://x/a?filename=new.xlsx", "Dictionary")}
    result, actions = merge(base, ours, theirs)
    assert actions == {"k": Action.MERGE}
    assert result["k"].url == "https://x/a?filename=new.xlsx"
    assert result["k"].fields["description"] == "Curated words"


def test_field_decisions_are_recorded() -> None:
    base = {"k": res("u", "Old")}
    ours = {"k": res("u", "Old")}
    theirs = {"k": res("u", "New")}
    _, decisions = merge_resources(base, ours, theirs, FIELDS)
    name = next(d for d in decisions[0].fields if d.field == "name")
    assert (name.result, name.decision) == ("New", Decision.TAKE_THEIRS)


def test_portal_order_is_kept_and_additions_go_last() -> None:
    ours = {"b": res("b"), "a": res("a")}
    theirs = {"a": res("a"), "c": res("c"), "b": res("b")}
    result, _ = merge(dict(ours), ours, theirs)
    assert list(result) == ["b", "a", "c"]
