from __future__ import annotations

from harvester.identity import Bound, Create, Fail, PortalRecord, resolve_identity

CURATED = PortalRecord(
    id="b7026433-3c1d-4e60-9e22-91c52d04d836",
    name="cultureapolicy--parks-permit-areas",  # renamed by a curator in May
    source_url="https://data.cityofnewyork.us/d/c5vm-g2dk",
)
SOURCE = "https://data.cityofnewyork.us/d/c5vm-g2dk"
DERIVED_NAME = "cultureapolicy--c5vm-g2dk"


def resolve(**overrides: object) -> object:
    args: dict[str, object] = {
        "binding_id": None,
        "configured_id": None,
        "create_name": DERIVED_NAME,
        "expected_source_url": SOURCE,
        "record_by_id": None,
        "record_by_name": None,
    }
    args.update(overrides)
    return resolve_identity(**args)  # type: ignore[arg-type]


def test_existing_binding_survives_a_rename() -> None:
    result = resolve(binding_id=CURATED.id, record_by_id=CURATED)
    assert result == Bound(record_id=CURATED.id, new_binding=False)


def test_configured_id_creates_the_binding() -> None:
    result = resolve(configured_id=CURATED.id, record_by_id=CURATED)
    assert result == Bound(record_id=CURATED.id, new_binding=True)


def test_no_id_and_free_name_creates() -> None:
    assert resolve() == Create(name=DERIVED_NAME)


def test_never_adopts_a_record_by_name() -> None:
    """The May incident: the derived name now belongs to an uncurated duplicate."""
    duplicate = PortalRecord(
        id="f85f87cc-37ce-462f-949d-048389737d8e", name=DERIVED_NAME, source_url=SOURCE
    )
    result = resolve(record_by_name=duplicate)
    assert isinstance(result, Fail)
    assert "never adopted by name" in result.reason


def test_missing_bound_record_fails() -> None:
    result = resolve(binding_id=CURATED.id, record_by_id=None)
    assert isinstance(result, Fail)


def test_source_mismatch_fails() -> None:
    wrong = PortalRecord(
        id=CURATED.id, name=CURATED.name, source_url="https://data.cityofnewyork.us/d/zzzz-zzzz"
    )
    result = resolve(configured_id=CURATED.id, record_by_id=wrong)
    assert isinstance(result, Fail)
    assert "Source URL" in result.reason


def test_binding_and_config_disagreement_fails() -> None:
    result = resolve(
        binding_id=CURATED.id,
        configured_id="00000000-0000-4000-8000-000000000000",
        record_by_id=CURATED,
    )
    assert isinstance(result, Fail)
    assert "disagrees" in result.reason


def test_derived_dataset_skips_the_source_check() -> None:
    derived = PortalRecord(id=CURATED.id, name="cultureapolicy--x", source_url=None)
    result = resolve(configured_id=CURATED.id, record_by_id=derived, expected_source_url=None)
    assert result == Bound(record_id=CURATED.id, new_binding=True)
