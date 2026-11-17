from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from harvester.merge.normalize import Record, normalize, to_package

FIXTURES = Path(__file__).parent / "fixtures"
FIELDS = ("title", "notes", "author", "license_id", "tags", "groups")
RESOURCE_FIELDS = ("name", "description", "format")
PORTAL_FIXTURES = sorted((FIXTURES / "portal").glob("*.json"))


def norm(package: dict[str, Any]) -> Record:
    return normalize(
        package,
        fields=FIELDS,
        resource_fields=RESOURCE_FIELDS,
        volatile_extras=frozenset({"Last Updated From Source"}),
    )


def test_empty_values_are_equivalent() -> None:
    empties: list[object] = [None, "", "   ", []]
    for empty in empties:
        assert norm({"notes": empty, "tags": empty}).fields["notes"] is None
        assert norm({"notes": empty, "tags": empty}).fields["tags"] is None


def test_strings_are_trimmed_including_non_breaking_spaces() -> None:
    assert norm({"title": "  Bedford Stuyvesant\xa0"}).fields["title"] == "Bedford Stuyvesant"


def test_tags_compare_by_name_whatever_shape_ckan_returns() -> None:
    sent = norm({"tags": [{"name": "b"}, {"name": "a"}]})
    returned = norm(
        {"tags": [{"name": "a", "display_name": "a", "id": "1", "state": "active"}, {"name": "b"}]}
    )
    assert sent == returned
    assert returned.fields["tags"] == ("a", "b")


def test_volatile_extras_are_excluded() -> None:
    record = norm(
        {
            "extras": [
                {"key": "Last Updated From Source", "value": "now"},
                {"key": "Source URL", "value": "s"},
            ]
        }
    )
    assert record.extras == {"Source URL": "s"}


def test_duplicate_resource_keys_are_both_kept() -> None:
    record = norm({"resources": [{"url": "u", "name": "1"}, {"url": "u", "name": "2"}]})
    assert list(record.resources) == ["u", "u#2"]


@pytest.mark.parametrize("path", PORTAL_FIXTURES, ids=lambda p: p.stem[:8])
def test_real_package_show_normalizes_idempotently(path: Path) -> None:
    """A recorded PortalJS response, normalized, survives a round trip unchanged."""
    once = norm(json.loads(path.read_text()))
    twice = norm(to_package(once))
    assert once == twice


@pytest.mark.parametrize("path", PORTAL_FIXTURES, ids=lambda p: p.stem[:8])
def test_snapshot_json_round_trip(path: Path) -> None:
    record = norm(json.loads(path.read_text()))
    stored = json.loads(json.dumps(record.to_json()))
    assert Record.from_json(stored) == record


def test_recorded_record_has_the_expected_shape() -> None:
    record = norm(
        json.loads((FIXTURES / "portal/b7026433-3c1d-4e60-9e22-91c52d04d836.json").read_text())
    )
    assert record.fields["title"] == "Parks Permit Areas"
    tags = record.fields["tags"]
    assert isinstance(tags, tuple) and tags
    # Curated resource descriptions from §15.1 are present.
    descriptions = {r.fields["description"] for r in record.resources.values()}
    assert "Data Dictionary" in descriptions
