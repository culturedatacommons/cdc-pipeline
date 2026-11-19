"""The one-time seed of records that existed before this pipeline.

A first run against an existing record normally adopts the portal as it is. For these
records that would be wrong: they stopped updating in May 2026, and the old harvester's
merge had frozen every untouched field at its March 2026 value. Adopting them would treat
months of missed upstream changes as curator edits, permanently. So instead:

1. `harvester seed report` writes `migration/seed-decisions.yml`: every governed field
   where the portal and upstream differ, each defaulting to `keep`, with the value the
   record's May 2026 duplicate holds as a hint (it's upstream as of 2026-05-17, untouched by
   curators).
2. A curator changes `keep` to `take_upstream` where upstream should win, and approves
   any upstream resources missing from the portal, in a reviewed PR.
3. The seed run (dry first) applies exactly those decisions, then records the first
   snapshot. From then on the record syncs normally.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict

from harvester.config import Config, MirrorEntry
from harvester.merge.normalize import Record, Value
from harvester.merge.plan import SeedDecisions

MIGRATION_DIR = Path(__file__).resolve().parents[2] / "migration"
SEED_PATH = MIGRATION_DIR / "seed-decisions.yml"
DUPLICATES_PATH = MIGRATION_DIR / "duplicates.yml"

HINT_UNCURATED = (
    "The portal still matches the May 2026 copy, so this field was probably never curated "
    "and upstream has changed since: likely take_upstream."
)
HINT_CURATED = (
    "The portal differs from the May 2026 copy: probably a curator's edit, or an upstream "
    "change between March and May. A person decides."
)


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class FieldChoice(_Strict):
    decision: Literal["keep", "take_upstream"] = "keep"
    portal: Any = None
    upstream: Any = None
    may_2026: Any = None  # the duplicate's value: upstream on 2026-05-17
    hint: str | None = None


class ResourceChoice(_Strict):
    decision: Literal["skip", "add"] = "skip"
    name: str | None = None
    url: str


class DatasetSeed(_Strict):
    fields: dict[str, FieldChoice] = {}
    resources: dict[str, ResourceChoice] = {}
    # Applied by the seed regardless: upstream provenance extras, and removing the old
    # harvester's timestamp. Listed so the reviewer sees everything that will change.
    also: list[str] = []


class SeedFile(_Strict):
    datasets: dict[str, DatasetSeed] = {}


class Duplicate(_Strict):
    id: str
    name: str


class DuplicatesFile(_Strict):
    duplicates: dict[str, Duplicate]


def load_duplicates(path: Path = DUPLICATES_PATH) -> dict[str, Duplicate]:
    return DuplicatesFile.model_validate(yaml.safe_load(path.read_text())).duplicates


class SeedOutOfDate(Exception):
    """The portal or upstream changed since the seed file was reviewed."""


@dataclass(frozen=True)
class ReviewedSeed:
    """One dataset's reviewed decisions, plus what the reviewer saw when deciding.

    The seed locks in its result: it records the first snapshot, after which any
    difference it left in place counts as a curator's edit. So before applying, it checks
    that the portal and upstream still hold what was reviewed. Otherwise a field that
    changed after the report would be decided by nobody.
    """

    decisions: SeedDecisions
    expected: Mapping[str, tuple[Any, Any]]  # field -> (portal, upstream), as shown
    reviewed_resources: frozenset[str]  # every resource key in the file, added or skipped

    def problems(self, *, ours: Record, theirs: Record, pinned: frozenset[str]) -> list[str]:
        found: list[str] = []
        for field, upstream in theirs.fields.items():
            if field in pinned:
                continue
            now = (_shown(ours.fields.get(field)), _shown(upstream))
            if field in self.expected:
                if now != self.expected[field]:
                    found.append(f"{field} changed since it was reviewed")
            elif now[0] != now[1]:
                found.append(f"{field} now differs between the portal and upstream, unreviewed")
        for key in theirs.resources.keys() - ours.resources.keys():
            if key not in self.reviewed_resources:
                found.append(f"upstream resource {key} appeared since the report")
        return found


def reviewed(entry: DatasetSeed) -> ReviewedSeed:
    return ReviewedSeed(
        decisions=SeedDecisions(
            take_upstream=frozenset(
                f for f, c in entry.fields.items() if c.decision == "take_upstream"
            ),
            add_resources=frozenset(k for k, c in entry.resources.items() if c.decision == "add"),
        ),
        expected={f: (c.portal, c.upstream) for f, c in entry.fields.items()},
        reviewed_resources=frozenset(entry.resources),
    )


def has_reviewed_decisions(path: Path) -> bool:
    """Whether a seed file has any decision other than the defaults (keep, skip)."""
    if not path.exists():
        return False
    seed = SeedFile.model_validate(yaml.safe_load(path.read_text()) or {})
    return any(
        c.decision != "keep" for e in seed.datasets.values() for c in e.fields.values()
    ) or any(c.decision != "skip" for e in seed.datasets.values() for c in e.resources.values())


def load_seed_decisions(config: Config, path: Path = SEED_PATH) -> dict[str, ReviewedSeed]:
    """The reviewed file, checked against datasets.yml: a misspelled dataset or field would
    otherwise be silently ignored, and its approved value lost."""
    seed = SeedFile.model_validate(yaml.safe_load(path.read_text()) or {})
    governed = set(config.governed_fields())
    bound = {e.slug: e for e in config.datasets if isinstance(e, MirrorEntry) and e.portal.id}
    problems: list[str] = []
    for slug, entry in seed.datasets.items():
        if slug not in bound:
            problems.append(f"{slug} isn't a bound mirror in datasets.yml")
            continue
        pinned = config.pinned_fields(bound[slug])
        for field in entry.fields:
            if field not in governed:
                problems.append(f"{slug}: {field!r} isn't a governed field")
            elif field in pinned:
                problems.append(f"{slug}: {field!r} is pinned; the seed never writes it")
    if problems:
        raise ValueError("seed-decisions.yml: " + "; ".join(problems))
    return {slug: reviewed(entry) for slug, entry in seed.datasets.items()}


def report_entry(
    *,
    ours: Record,
    theirs: Record,
    duplicate: Record | None,
    pinned: frozenset[str],
    retired_extras: frozenset[str],
) -> DatasetSeed:
    entry = DatasetSeed()
    for field, upstream in theirs.fields.items():
        portal = ours.fields.get(field)
        if field in pinned or portal == upstream:
            continue
        may = duplicate.fields.get(field) if duplicate else None
        hint = None
        if duplicate is not None:
            hint = HINT_UNCURATED if portal == may else HINT_CURATED
        entry.fields[field] = FieldChoice(
            portal=_shown(portal), upstream=_shown(upstream), may_2026=_shown(may), hint=hint
        )
    for key, resource in theirs.resources.items():
        if key not in ours.resources:
            entry.resources[key] = ResourceChoice(
                name=resource.fields.get("name"), url=resource.url
            )
    for key in sorted(retired_extras & ours.extras.keys()):
        entry.also.append(f"removes the old extra `{key}`")
    for key, value in theirs.extras.items():
        if ours.extras.get(key) != value:
            entry.also.append(f"sets the extra `{key}` to {value!r}")
    return entry


def render(report: Mapping[str, DatasetSeed]) -> str:
    """The seed file, with long and multi-line text kept readable."""
    header = (
        "# Seed decisions for records that existed before this pipeline. Generated by\n"
        "# `harvester seed report`; review in a PR.\n"
        "#\n"
        "# For each field, set `decision` to `keep` (the portal's value stays) or\n"
        "# `take_upstream`. For each resource, `skip` or `add`. `portal` and `upstream` are\n"
        "# what you saw when deciding: the seed refuses to run if the portal or upstream no\n"
        "# longer match them, and asks for a fresh report. `may_2026` and `hint` help decide.\n\n"
    )
    data = {"datasets": {slug: e.model_dump(exclude_defaults=False) for slug, e in report.items()}}
    return header + yaml.dump(data, Dumper=_Dumper, sort_keys=False, allow_unicode=True, width=88)


def _shown(value: Value) -> Any:
    """A value as the seed file shows it, and as it reads back: lists for name lists, and
    plain line breaks. Socrata's text uses Windows line endings, which YAML can only show
    escaped."""
    if isinstance(value, tuple):
        return list(value)
    return value.replace("\r\n", "\n") if isinstance(value, str) else value


class _Dumper(yaml.SafeDumper):
    pass


def _str(dumper: yaml.SafeDumper, text: str) -> yaml.ScalarNode:
    style = "|" if "\n" in text else None
    # PyYAML's type stubs leave represent_scalar's value parameter untyped.
    return dumper.represent_scalar("tag:yaml.org,2002:str", text, style=style)  # pyright: ignore[reportUnknownMemberType]


_Dumper.add_representer(str, _str)
