from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from harvester import cli
from harvester.config import (
    Config,
    DerivedEntry,
    MirrorEntry,
    SocrataSource,
    group_name,
    load_config,
)

REPO = Path(__file__).resolve().parents[1]

BASE: dict[str, Any] = {
    "version": 1,
    "target": {"type": "portaljs-cloud", "url": "https://example.org", "org": "org"},
    "defaults": {"merge": {"fields": ["title", "notes", "tags"]}},
    "datasets": [],
}
UUID_A = "00000000-0000-4000-8000-00000000000a"
UUID_B = "00000000-0000-4000-8000-00000000000b"


def socrata(slug: str, four_by_four: str, **extra: Any) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "slug": slug,
        "source": {"type": "socrata", "url": "https://data.example.org", "id": four_by_four},
    }
    entry.update(extra)
    return entry


def derived(slug: str, inputs: list[str], **extra: Any) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "kind": "derived",
        "slug": slug,
        "inputs": inputs,
        "transform": f"transforms/{slug}.sql",
        "outputs": ["csv"],
        "columns": {"a": "A column."},
        "metadata": {"title": slug, "license_id": "cc-by"},
    }
    entry.update(extra)
    return entry


def config(*entries: dict[str, Any], **overrides: Any) -> Config:
    data = copy.deepcopy(BASE)
    data["datasets"] = list(entries)
    data.update(overrides)
    return Config.model_validate(data)


# The records that predate the pipeline. Curators renamed six of them, and their old
# names belong to retired duplicates, so they must stay bound by id, never found by name.
LEGACY = (
    "dcla-programs-funding",
    "citywide-marketing-directory",
    "parks-permit-areas",
    "art-in-doe-buildings",
    "parks-permit-areas-map",
    "outdoor-public-art-inventory",
    "nyc-parks-monuments",
)


def test_repo_datasets_file_loads_and_legacy_records_stay_bound_by_id() -> None:
    cfg = load_config(REPO / "datasets.yml")
    mirrors = {e.slug: e for e in cfg.datasets if isinstance(e, MirrorEntry)}
    for slug in LEGACY:
        assert mirrors[slug].portal.id, f"{slug} must be bound by portal.id"


def test_kind_defaults_to_mirror() -> None:
    cfg = config(socrata("a", "aaaa-aaaa"))
    assert isinstance(cfg.entry("a"), MirrorEntry)


def test_unknown_key_is_rejected() -> None:
    with pytest.raises(ValidationError, match="Extra inputs"):
        config(socrata("a", "aaaa-aaaa", protal={"id": UUID_A}))


def test_duplicate_slug_is_rejected() -> None:
    with pytest.raises(ValidationError, match="used more than once"):
        config(socrata("a", "aaaa-aaaa"), socrata("a", "bbbb-bbbb"))


def test_same_source_twice_is_rejected() -> None:
    with pytest.raises(ValidationError, match="same source"):
        config(socrata("a", "aaaa-aaaa"), socrata("b", "aaaa-aaaa"))


def test_duplicate_portal_id_is_rejected() -> None:
    with pytest.raises(ValidationError, match=r"share portal\.id"):
        config(
            socrata("a", "aaaa-aaaa", portal={"id": UUID_A}),
            socrata("b", "bbbb-bbbb", portal={"id": UUID_A}),
        )


def test_input_cannot_read_a_record_the_pipeline_writes() -> None:
    reader = {
        "kind": "input",
        "slug": "reader",
        "source": {"type": "portal", "id": UUID_A, "resource": "r"},
    }
    with pytest.raises(ValidationError, match="which a writes"):
        config(socrata("a", "aaaa-aaaa", portal={"id": UUID_A}), reader)


def test_pin_must_be_a_governed_field() -> None:
    with pytest.raises(ValidationError, match="isn't a governed field"):
        config(socrata("a", "aaaa-aaaa", merge={"pin": ["language"]}))


def test_socrata_mirror_rejects_metadata_block() -> None:
    with pytest.raises(ValidationError, match="takes its metadata from Socrata"):
        config(socrata("a", "aaaa-aaaa", metadata={"title": "x"}))


def test_file_mirror_requires_metadata() -> None:
    entry = {"slug": "f", "source": {"type": "file", "url": "https://example.org/f.csv"}}
    with pytest.raises(ValidationError, match="needs a `metadata:` block"):
        config(entry)


def test_derived_without_license_loads_but_cannot_be_published() -> None:
    entry = derived("d", ["a"], metadata={"title": "d"})
    unlicensed = config(socrata("a", "aaaa-aaaa"), entry).entry("d")
    assert isinstance(unlicensed, DerivedEntry)
    assert unlicensed.unlicensed
    with pytest.raises(ValueError, match="can't be published"):
        unlicensed.license_to_publish()

    licensed = config(socrata("a", "aaaa-aaaa"), derived("d", ["a"])).entry("d")
    assert isinstance(licensed, DerivedEntry)
    assert licensed.license_to_publish() == "cc-by"


def test_check_config_warns_about_unlicensed_derived_entries(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert cli.main(["check-config"]) == 0
    assert "queens-arts-organizations has no metadata.license_id" in capsys.readouterr().err


def test_derived_needs_an_input() -> None:
    with pytest.raises(ValidationError, match="at least 1"):
        config(derived("d", []))


def airtable(slug: str, **source: Any) -> dict[str, Any]:
    return {
        "kind": "input",
        "slug": slug,
        "source": {
            "type": "airtable",
            "base": "appAAAAAAAAAAAAAA",
            "table": "tblBBBBBBBBBBBBBB",
            "fields": ["Name"],
            **source,
        },
    }


def test_derived_from_one_airtable_input_is_accepted() -> None:
    cfg = config(airtable("a", view="main", filter="{Approved}=TRUE()"), derived("d", ["a"]))
    assert isinstance(cfg.entry("d"), DerivedEntry)


@pytest.mark.parametrize(
    ("source", "message"),
    [
        ({"fields": []}, "at least 1"),
        ({"fields": ["Name", "Name"]}, "more than once"),
        ({"base": "notabase"}, "pattern"),
    ],
)
def test_airtable_source_is_validated(source: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        config(airtable("a", **source))


def test_airtable_cannot_be_a_mirror() -> None:
    entry = airtable("a")
    del entry["kind"]  # defaults to mirror
    with pytest.raises(ValidationError):
        config(entry)


def test_derived_unknown_input_is_rejected() -> None:
    with pytest.raises(ValidationError, match="unknown input 'missing'"):
        config(socrata("a", "aaaa-aaaa"), derived("d", ["a", "missing"]))


def test_derived_cycle_is_rejected() -> None:
    with pytest.raises(ValidationError, match="cycle"):
        config(
            socrata("a", "aaaa-aaaa"),
            derived("x", ["a", "y"]),
            derived("y", ["a", "x"]),
        )


def test_derived_chain_without_cycle_is_accepted() -> None:
    cfg = config(
        socrata("a", "aaaa-aaaa"),
        socrata("b", "bbbb-bbbb"),
        derived("x", ["a", "b"]),
        derived("y", ["a", "x"]),
    )
    assert isinstance(cfg.entry("y"), DerivedEntry)


def test_check_types_parse() -> None:
    checks = [
        {"row_count": {"min": 33, "max": 33}},
        {"not_null": ["a"]},
        {"unique": ["a"]},
        {"row_count_change": {"max_pct": 10}},
        {"sql": "transforms/checks/x.sql"},
    ]
    cfg = config(
        socrata("a", "aaaa-aaaa"),
        socrata("b", "bbbb-bbbb"),
        derived("d", ["a", "b"], checks=checks),
    )
    entry = cfg.entry("d")
    assert isinstance(entry, DerivedEntry)
    assert len(entry.checks) == 5


def test_create_names() -> None:
    cfg = config(
        socrata("a", "aaaa-aaaa"),
        socrata("b", "bbbb-bbbb", portal={"name": "org--friendly"}),
        derived("d", ["a", "b"]),
    )
    a, b, d = (cfg.entry(s) for s in ("a", "b", "d"))
    assert isinstance(a, MirrorEntry)
    assert isinstance(b, MirrorEntry)
    assert isinstance(d, DerivedEntry)
    assert cfg.create_name(a) == "org--aaaa-aaaa"  # same as the old harvester's names
    assert cfg.create_name(b) == "org--friendly"
    assert cfg.create_name(d) == "org--d"


def test_source_url_matches_the_existing_extra() -> None:
    source = SocrataSource(type="socrata", url="https://data.cityofnewyork.us/", id="y6fv-k6p7")
    assert source.source_url == "https://data.cityofnewyork.us/d/y6fv-k6p7"


def test_group_name() -> None:
    assert group_name("dcla-programs-funding") == "dcla_programs_funding"


def test_collections_combine_defaults_and_entry() -> None:
    data = copy.deepcopy(BASE)
    data["defaults"] = {"merge": {"fields": ["title", "groups"]}, "collections": ["org-group--all"]}
    data["datasets"] = [socrata("a", "aaaa-aaaa", collections=["org-group--maps"])]
    cfg = Config.model_validate(data)
    entry = cfg.entry("a")
    assert isinstance(entry, MirrorEntry)
    assert cfg.collections_for(entry) == {"org-group--all", "org-group--maps"}


def test_collections_require_groups_to_be_governed() -> None:
    data = copy.deepcopy(BASE)  # governed fields: title, notes, tags
    data["defaults"]["collections"] = ["org-group--all"]
    data["datasets"] = [socrata("a", "aaaa-aaaa")]
    with pytest.raises(ValidationError, match=r"`groups` must be in defaults\.merge\.fields"):
        Config.model_validate(data)


def test_input_link_must_be_a_web_address() -> None:
    with pytest.raises(ValidationError, match="pattern"):
        config({**airtable("a"), "link": "flushingtownhall.github.io"})


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (["datasets"], "mome-film-permits"),  # mirrors and inputs, by default
        (["datasets"], "queens-arts-organizations-airtable"),
        (["datasets", "--kind", "derived"], '["queens-arts-organizations"]'),
        (["datasets", "--kind", "derived", "--only", "mome-film-permits"], "[]"),
        (["datasets", "--only", "queens-arts-organizations"], "[]"),
    ],
)
def test_datasets_lists_each_kind_for_its_job(
    args: list[str], expected: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(args) == 0
    assert expected in capsys.readouterr().out


def test_datasets_rejects_an_unknown_slug(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["datasets", "--only", "no-such-dataset"]) == 2
