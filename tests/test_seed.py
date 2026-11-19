from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from merge_helpers import rec, res

from harvester.config import Config, MirrorEntry, load_default_config
from harvester.seed import (
    HINT_CURATED,
    HINT_UNCURATED,
    SEED_PATH,
    has_reviewed_decisions,
    load_seed_decisions,
    render,
    report_entry,
)

RETIRED = frozenset({"Last Harvested At"})


def test_report_lists_only_differing_unpinned_fields_with_hints() -> None:
    ours = rec(
        {"title": "Same", "author": "NYC OpenData", "notes": "Curated", "tags": ("Curated",)},
        extras={"Last Harvested At": "t", "Category": "Old"},
    )
    theirs = rec(
        {"title": "Same", "author": "NYC Parks Team", "notes": "Upstream", "tags": ("dpr",)},
        {"k": res("https://x/rows.csv", "Data")},
        {"Category": "New"},
    )
    may = rec({"title": "Same", "author": "NYC OpenData", "notes": "Upstream in May"})
    entry = report_entry(
        ours=ours, theirs=theirs, duplicate=may, pinned=frozenset({"tags"}), retired_extras=RETIRED
    )
    assert set(entry.fields) == {"author", "notes"}  # title equal, tags pinned
    assert entry.fields["author"].hint == HINT_UNCURATED  # portal still matches May
    assert entry.fields["notes"].hint == HINT_CURATED
    assert all(c.decision == "keep" for c in entry.fields.values())  # nothing changes by default
    assert entry.resources["k"].decision == "skip"
    assert entry.also == [
        "removes the old extra `Last Harvested At`",
        "sets the extra `Category` to 'New'",
    ]


TOY_CONFIG = Config.model_validate(
    {
        "version": 1,
        "target": {"type": "portaljs-cloud", "url": "https://example.org", "org": "org"},
        "defaults": {"merge": {"fields": ["notes", "author", "tags"], "pin": ["tags"]}},
        "datasets": [
            {
                "slug": "ds",
                "source": {"type": "socrata", "url": "https://d.org", "id": "abcd-1234"},
                "portal": {"id": "00000000-0000-4000-8000-00000000000a"},
            }
        ],
    }
)
OURS = rec({"notes": "line one\r\nline two", "author": "a"})
THEIRS = rec({"notes": "new", "author": "b"}, {"k": res("u")})


def reviewed_file(tmp_path: Path, edit: Callable[[dict[str, Any]], None] | None = None) -> Path:
    entry = report_entry(
        ours=OURS, theirs=THEIRS, duplicate=None, pinned=frozenset(), retired_extras=RETIRED
    )
    data = yaml.safe_load(render({"ds": entry}))
    if edit:
        edit(data["datasets"]["ds"])
    path = tmp_path / "seed.yml"
    path.write_text(yaml.safe_dump(data))
    return path


def test_rendered_file_round_trips_into_decisions(tmp_path: Path) -> None:
    def review(ds: dict[str, Any]) -> None:
        assert ds["fields"]["notes"]["portal"] == "line one\nline two"  # shown with plain breaks
        ds["fields"]["author"]["decision"] = "take_upstream"
        ds["resources"]["k"]["decision"] = "add"

    [(slug, seed)] = load_seed_decisions(TOY_CONFIG, reviewed_file(tmp_path, review)).items()
    assert slug == "ds"
    assert seed.decisions.take_upstream == frozenset({"author"})
    assert seed.decisions.add_resources == frozenset({"k"})
    # Unchanged since the report: nothing to object to.
    assert seed.problems(ours=OURS, theirs=THEIRS, pinned=frozenset()) == []


def test_seed_refuses_values_that_changed_after_review(tmp_path: Path) -> None:
    [seed] = load_seed_decisions(TOY_CONFIG, reviewed_file(tmp_path)).values()
    newer = rec({"notes": "newer still", "author": "b"}, {"k": res("u")})
    assert seed.problems(ours=OURS, theirs=newer, pinned=frozenset()) == [
        "notes changed since it was reviewed"
    ]
    # A field that was equal at report time but differs now was never reviewed.
    drifted = rec({"notes": "new", "author": "b", "tags": None}, {"k": res("u"), "k2": res("v")})
    ours = rec({"notes": "line one\r\nline two", "author": "a", "tags": None})
    problems = seed.problems(ours=ours, theirs=drifted, pinned=frozenset())
    assert problems == ["upstream resource k2 appeared since the report"]


def test_misspelled_or_pinned_fields_are_rejected(tmp_path: Path) -> None:
    def typo(ds: dict[str, Any]) -> None:
        ds["fields"]["note"] = ds["fields"].pop("notes")
        ds["fields"]["tags"] = {"decision": "take_upstream"}

    with pytest.raises(ValueError, match=r"'note' isn't a governed field.*'tags' is pinned"):
        load_seed_decisions(TOY_CONFIG, reviewed_file(tmp_path, typo))


def test_repo_seed_file_is_valid() -> None:
    """Loading validates slugs and field names against datasets.yml."""
    config = load_default_config()
    bound = {e.slug for e in config.datasets if isinstance(e, MirrorEntry) and e.portal.id}
    assert set(load_seed_decisions(config, SEED_PATH)) <= bound


def test_overwrite_guard_spots_reviewed_decisions(tmp_path: Path) -> None:
    assert not has_reviewed_decisions(tmp_path / "missing.yml")
    assert not has_reviewed_decisions(reviewed_file(tmp_path))  # all defaults

    def review(ds: dict[str, Any]) -> None:
        ds["fields"]["author"]["decision"] = "take_upstream"

    assert has_reviewed_decisions(reviewed_file(tmp_path, review))
