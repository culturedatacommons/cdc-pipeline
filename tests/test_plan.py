from __future__ import annotations

import pytest
from merge_helpers import rec, res

from harvester.merge.normalize import Record
from harvester.merge.plan import Mode, SeedDecisions, build_plan, should_advance_snapshot
from harvester.merge.three_way import Decision

RETIRED = frozenset({"Last Harvested At"})


def decisions(plan_fields: tuple[object, ...]) -> dict[str, Decision]:
    return {d.field: d.decision for d in plan_fields}  # type: ignore[attr-defined]


# --- Modes -------------------------------------------------------------------------------


def test_create_writes_everything_from_upstream() -> None:
    theirs = rec({"title": "T", "notes": None}, {"k": res("u")}, {"Source URL": "s"})
    plan = build_plan(base=None, ours=None, theirs=theirs)
    assert plan.mode is Mode.CREATE
    assert plan.changes == {
        "title": "T",
        "resources": {"k": res("u")},
        "extras": {"Source URL": "s"},
    }


def test_create_leaves_pinned_fields_empty() -> None:
    """Pinned tags never come from upstream, so a new record doesn't add Socrata's tags to
    the curators' vocabulary."""
    theirs = rec({"title": "T", "tags": ("dpr", "parks")})
    plan = build_plan(base=None, ours=None, theirs=theirs, pinned=frozenset({"tags"}))
    assert plan.changes == {"title": "T", "resources": {}, "extras": {}}
    assert decisions(plan.fields) == {"title": Decision.CREATED, "tags": Decision.PINNED}


def test_cold_start_changes_nothing() -> None:
    """With no snapshot, adopt the portal as-is, whatever upstream says."""
    ours = rec({"title": "Curated"}, {"k": res("u", "Mine")}, {"Last Harvested At": "x"})
    theirs = rec({"title": "Upstream"}, {"k": res("u"), "new": res("n")}, {"Source URL": "s"})
    plan = build_plan(base=None, ours=ours, theirs=theirs, retired_extras=RETIRED)
    assert plan.mode is Mode.COLD_START
    assert plan.is_empty
    assert decisions(plan.fields) == {"title": Decision.ADOPTED}
    # The new upstream resource is recorded for the seed report, not applied.
    assert "new" not in plan.result.resources
    assert {d.key for d in plan.resources} == {"k", "new"}


def test_seed_applies_only_reviewed_decisions() -> None:
    ours = rec(
        {"title": "Curated", "notes": "Stale March text"},
        {"k": res("u", "Mine")},
        {"Last Harvested At": "x", "Source URL": "s", "Curator note": "keep me"},
    )
    theirs = rec(
        {"title": "Upstream", "notes": "Current text"},
        {"k": res("u"), "new": res("n"), "unapproved": res("z")},
        {"Source URL": "s", "Category": "Recreation"},
    )
    seed = SeedDecisions(take_upstream=frozenset({"notes"}), add_resources=frozenset({"new"}))
    plan = build_plan(base=None, ours=ours, theirs=theirs, seed=seed, retired_extras=RETIRED)
    assert plan.mode is Mode.SEED
    assert decisions(plan.fields) == {"title": Decision.SEED_KEEP, "notes": Decision.SEED_TAKE}
    assert plan.result.fields == {"title": "Curated", "notes": "Current text"}
    assert set(plan.result.resources) == {"k", "new"}  # nothing removed, only approved added
    assert plan.result.resources["k"].fields["name"] == "Mine"
    # Retired key removed, provenance updated, curator extras kept.
    assert plan.result.extras == {
        "Source URL": "s",
        "Category": "Recreation",
        "Curator note": "keep me",
    }


def test_seed_never_overrides_a_pin() -> None:
    ours = rec({"title": "Curated"})
    theirs = rec({"title": "Upstream"})
    seed = SeedDecisions(take_upstream=frozenset({"title"}))
    plan = build_plan(base=None, ours=ours, theirs=theirs, seed=seed, pinned=frozenset({"title"}))
    assert decisions(plan.fields) == {"title": Decision.PINNED}
    assert plan.is_empty


@pytest.mark.parametrize(
    ("base", "ours", "seed", "message"),
    [
        (rec(), None, None, "record doesn't"),
        (None, None, SeedDecisions(), "only to existing records"),
        (rec(), rec(), SeedDecisions(), "only before the first snapshot"),
    ],
)
def test_impossible_states_are_refused(
    base: Record | None, ours: Record | None, seed: SeedDecisions | None, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        build_plan(base=base, ours=ours, theirs=rec(), seed=seed)


# --- Normal runs -------------------------------------------------------------------------


def test_upstream_correction_reaches_an_untouched_field() -> None:
    """The old harvester's defect: upstream fixes never reached a field that had a value."""
    base = rec({"title": "Typo"})
    plan = build_plan(base=base, ours=rec({"title": "Typo"}), theirs=rec({"title": "Fixed"}))
    assert plan.changes == {"title": "Fixed"}


def test_nothing_changed_means_no_write() -> None:
    same = rec({"title": "T"}, {"k": res("u")}, {"Source URL": "s"})
    plan = build_plan(base=same, ours=same, theirs=same)
    assert plan.is_empty


def test_curator_edit_is_stable_across_runs() -> None:
    """The snapshot tracks upstream, so a curated value is kept indefinitely."""
    upstream_v1 = rec({"title": "Upstream"})
    curated = rec({"title": "Curator's title"})

    # Run 1: upstream changes too -> conflict, keep ours.
    upstream_v2 = rec({"title": "Upstream, revised"})
    run1 = build_plan(base=upstream_v1, ours=curated, theirs=upstream_v2)
    assert decisions(run1.fields) == {"title": Decision.CONFLICT}
    assert run1.is_empty
    assert should_advance_snapshot(run1, dry_run=False, write_succeeded=False)

    # Run 2: snapshot is now upstream_v2 (not the merged result) -> keep ours, no conflict.
    run2 = build_plan(base=upstream_v2, ours=curated, theirs=upstream_v2)
    assert decisions(run2.fields) == {"title": Decision.KEEP_OURS}
    assert run2.is_empty


def test_failed_write_does_not_lose_the_upstream_change() -> None:
    """If the snapshot advanced after a failed write, the next run would read the
    stale portal value as a curator edit and drop the upstream change for good."""
    base, ours = rec({"title": "Old"}), rec({"title": "Old"})
    theirs = rec({"title": "New"})
    run1 = build_plan(base=base, ours=ours, theirs=theirs)
    assert run1.changes == {"title": "New"}
    assert not should_advance_snapshot(run1, dry_run=False, write_succeeded=False)

    # Base stays put, so the next run computes the same change.
    run2 = build_plan(base=base, ours=ours, theirs=theirs)
    assert run2.changes == {"title": "New"}

    # Had the snapshot wrongly advanced, the change would be lost:
    wrong = build_plan(base=theirs, ours=ours, theirs=theirs)
    assert decisions(wrong.fields) == {"title": Decision.KEEP_OURS}
    assert wrong.is_empty


@pytest.mark.parametrize(
    ("changes", "dry_run", "write_succeeded", "advance"),
    [
        (False, False, False, True),  # empty plan: nothing to write, snapshot advances
        (True, False, True, True),
        (True, False, False, False),
        (True, True, True, False),  # dry runs never advance
        (False, True, False, False),
    ],
)
def test_should_advance_snapshot(
    changes: bool, dry_run: bool, write_succeeded: bool, advance: bool
) -> None:
    theirs = rec({"title": "New" if changes else "Old"})
    plan = build_plan(base=rec({"title": "Old"}), ours=rec({"title": "Old"}), theirs=theirs)
    assert (
        should_advance_snapshot(plan, dry_run=dry_run, write_succeeded=write_succeeded) is advance
    )


def test_pinned_field_keeps_ours_without_conflict() -> None:
    plan = build_plan(
        base=rec({"title": "A"}),
        ours=rec({"title": "Ours"}),
        theirs=rec({"title": "B"}),
        pinned=frozenset({"title"}),
    )
    assert decisions(plan.fields) == {"title": Decision.PINNED}
    assert plan.conflicts == ()
    assert plan.is_empty


def test_extras_provenance_follows_upstream_and_curator_keys_stay() -> None:
    base = rec(extras={"Source URL": "s", "Category": "Old", "Dropped": "x"})
    ours = rec(
        extras={
            "Source URL": "s",
            "Category": "Old",
            "Dropped": "x",
            "Curator note": "n",
            "Last Harvested At": "t",
        }
    )
    theirs = rec(extras={"Source URL": "s", "Category": "New"})
    plan = build_plan(base=base, ours=ours, theirs=theirs, retired_extras=RETIRED)
    assert plan.result.extras == {"Source URL": "s", "Category": "New", "Curator note": "n"}
    assert set(plan.changes) == {"extras"}


def test_changes_hold_only_what_differs_from_the_portal() -> None:
    base = rec({"title": "A", "notes": "N"}, {"k": res("u")})
    ours = rec({"title": "A", "notes": "Curated"}, {"k": res("u")})
    theirs = rec({"title": "B", "notes": "N"}, {"k": res("u")})
    plan = build_plan(base=base, ours=ours, theirs=theirs)
    assert plan.changes == {"title": "B"}


def test_resource_change_sends_the_whole_list() -> None:
    """CKAN replaces list fields whole, so the full merged list is sent."""
    base = rec(resources={"k": res("u")})
    ours = rec(resources={"k": res("u"), "mine": res("m", "Curator upload")})
    theirs = rec(resources={"k": res("u"), "new": res("n")})
    plan = build_plan(base=base, ours=ours, theirs=theirs)
    assert set(plan.changes["resources"]) == {"k", "mine", "new"}


# --- Collections -----------------------------------------------------------------------

HARVESTERS = frozenset({"org-group--harvesters"})
PINNED = frozenset({"groups"})


def test_new_record_starts_in_the_configured_collections() -> None:
    plan = build_plan(
        base=None,
        ours=None,
        theirs=rec({"title": "T", "groups": None}),
        pinned=PINNED,
        collections=HARVESTERS,
    )
    assert plan.changes["groups"] == ("org-group--harvesters",)
    assert decisions(plan.fields)["groups"] is Decision.ENSURED


def test_missing_collection_is_added_and_curator_collections_kept() -> None:
    upstream = rec({"groups": None})
    plan = build_plan(
        base=upstream,
        ours=rec({"groups": ("org-group--maps",)}),
        theirs=upstream,
        pinned=PINNED,
        collections=HARVESTERS,
    )
    assert plan.changes == {"groups": ("org-group--harvesters", "org-group--maps")}


def test_record_already_in_the_collection_needs_no_write() -> None:
    upstream = rec({"groups": None})
    ours = rec({"groups": ("org-group--harvesters", "org-group--maps")})
    plan = build_plan(
        base=upstream, ours=ours, theirs=upstream, pinned=PINNED, collections=HARVESTERS
    )
    assert plan.is_empty
    assert decisions(plan.fields)["groups"] is Decision.PINNED


def test_cold_start_waits_to_add_collections() -> None:
    plan = build_plan(
        base=None,
        ours=rec({"groups": None}),
        theirs=rec({"groups": None}),
        pinned=PINNED,
        collections=HARVESTERS,
    )
    assert plan.mode is Mode.COLD_START and plan.is_empty
