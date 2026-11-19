from __future__ import annotations

from typing import Any

from harvester.retire import check_duplicate
from harvester.sources.socrata import resource_key

SOURCE = "https://data.cityofnewyork.us/d/fc69-ufed"
CSV = {"url": "https://data.cityofnewyork.us/api/views/fc69-ufed/rows.csv", "name": "Data"}
UPLOAD = {"url": "https://blob.datopian.com/resources/x/simplified.geojson", "name": "simplified"}


def record(name: str, resources: list[dict[str, Any]], source: str = SOURCE) -> dict[str, Any]:
    return {
        "name": name,
        "resources": resources,
        "extras": [{"key": "Source URL", "value": source}],
    }


def check(duplicate: dict[str, Any] | None, canonical: dict[str, Any] | None) -> Any:
    return check_duplicate(
        "parks-permit-areas-map",
        expected_name="cultureapolicy--fc69-ufed",
        expected_source_url=SOURCE,
        duplicate=duplicate,
        canonical=canonical,
        resource_key=resource_key,
    )


def test_duplicate_with_only_upstream_resources_is_safe() -> None:
    result = check(record("cultureapolicy--fc69-ufed", [CSV]), record("canonical", [CSV]))
    assert result.safe


def test_curator_upload_on_the_duplicate_blocks_deletion() -> None:
    result = check(record("cultureapolicy--fc69-ufed", [CSV, UPLOAD]), record("canonical", [CSV]))
    assert not result.safe
    assert "simplified" in result.problems[0]


def test_once_copied_the_upload_no_longer_blocks() -> None:
    """Re-uploading gives the copy a new URL; it's recognized by name."""
    copy = {
        "url": "https://blob.datopian.com/resources/new-id/simplified.geojson",
        "name": "simplified",
    }
    result = check(
        record("cultureapolicy--fc69-ufed", [CSV, UPLOAD]), record("canonical", [CSV, copy])
    )
    assert result.safe


def test_a_different_file_with_a_different_name_still_blocks() -> None:
    other = {"url": "https://blob.datopian.com/resources/y/other.geojson", "name": "other"}
    result = check(
        record("cultureapolicy--fc69-ufed", [CSV, UPLOAD]), record("canonical", [CSV, other])
    )
    assert not result.safe


def test_wrong_record_is_refused() -> None:
    renamed = check(record("cultureapolicy--something-else", [CSV]), record("canonical", [CSV]))
    other_source = check(
        record("cultureapolicy--fc69-ufed", [CSV], source="https://x/d/zzzz-zzzz"),
        record("canonical", [CSV]),
    )
    assert not renamed.safe and not other_source.safe


def test_missing_records_are_refused() -> None:
    missing = check(None, record("canonical", [CSV]))
    assert not missing.safe and not missing.already_retired
    assert missing.problems == ("not found",)
    assert not check(record("cultureapolicy--fc69-ufed", [CSV]), None).safe


def test_already_deleted_duplicate_is_reported_as_retired() -> None:
    result = check({**record("cultureapolicy--fc69-ufed", [CSV]), "state": "deleted"}, None)
    assert result.already_retired
    assert not result.safe  # nothing left to delete
    assert result.problems == ()
