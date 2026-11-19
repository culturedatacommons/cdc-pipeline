"""Decide what the portal record should become.

`build_plan` takes the three normalized records (base, ours, theirs) and returns a `Plan`:
one decision per governed field and per resource, the record the portal should hold
afterward, and `changes`, the parts of it that differ from what's live now. An empty
`changes` means no write.

Which rules apply depends on what exists:

- CREATE (no snapshot, no record): create the record from theirs.
- COLD_START (no snapshot, record exists): adopt the portal as-is and change nothing.
  Without a snapshot there's no way to tell a curator's edit from a stale value, so
  every difference is assumed to be intentional.
- SEED (no snapshot, record exists, reviewed decisions given): apply only the fields a
  person approved. Used once for records that existed before this pipeline.
- NORMAL (snapshot and record exist): three-way merge of fields and resources.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from harvester.merge.normalize import Record, Resource, Value
from harvester.merge.resources import Action, ResourceDecision, merge_resources
from harvester.merge.three_way import Decision, FieldDecision, three_way


class Mode(StrEnum):
    CREATE = "create"
    COLD_START = "cold_start"
    SEED = "seed"
    NORMAL = "normal"


@dataclass(frozen=True)
class SeedDecisions:
    """The reviewed contents of `migration/seed-decisions.yml` for one dataset."""

    take_upstream: frozenset[str] = frozenset()
    add_resources: frozenset[str] = frozenset()


@dataclass(frozen=True)
class Plan:
    mode: Mode
    fields: tuple[FieldDecision, ...]
    resources: tuple[ResourceDecision, ...]
    result: Record
    # Field name -> new normalized value, for everything that differs from ours. Resources
    # and extras appear whole under "resources" and "extras", because CKAN replaces list
    # fields whole, even through package_patch.
    changes: Mapping[str, Any] = field(default_factory=dict[str, Any])

    @property
    def is_empty(self) -> bool:
        return not self.changes

    @property
    def conflicts(self) -> tuple[FieldDecision, ...]:
        return tuple(d for d in self.fields if d.decision is Decision.CONFLICT)


def build_plan(
    *,
    base: Record | None,
    ours: Record | None,
    theirs: Record,
    pinned: frozenset[str] = frozenset(),
    retired_extras: frozenset[str] = frozenset(),
    seed: SeedDecisions | None = None,
    collections: frozenset[str] = frozenset(),
) -> Plan:
    """`theirs` defines the governed fields; base and ours are read for the same fields.

    `retired_extras` are removed whenever the plan writes (e.g. `Last Harvested At`,
    now `Last Updated From Source`), except on cold start, which changes nothing.

    `collections` are added to the record's `groups` after the merge, and never removed.
    They come from config, not upstream, so they never enter theirs or the snapshot. On
    cold start they wait for the next run, since cold start changes nothing.
    """
    if ours is None:
        if base is not None:
            # A snapshot without a record means the bound record vanished; identity
            # checks must catch that before planning.
            raise ValueError("snapshot exists but the portal record doesn't")
        if seed is not None:
            raise ValueError("seed decisions apply only to existing records")
        return _create(theirs, pinned, collections)
    if base is None:
        if seed is None:
            return _cold_start(ours, theirs)
        return _seed(ours, theirs, seed, pinned, retired_extras, collections)
    if seed is not None:
        raise ValueError("seed decisions apply only before the first snapshot")
    return _normal(base, ours, theirs, pinned, retired_extras, collections)


def should_advance_snapshot(plan: Plan, *, dry_run: bool, write_succeeded: bool) -> bool:
    """Whether to record `snapshot := theirs` after this run.

    Never after a failed write: if upstream changed a field and the write failed, advancing
    would make the next run read the stale portal value as a curator edit, and the upstream
    change would be lost for good.
    """
    if dry_run:
        return False
    return plan.is_empty or write_succeeded


# --- Modes -------------------------------------------------------------------------------


def _create(theirs: Record, pinned: frozenset[str], collections: frozenset[str]) -> Plan:
    # A pinned field is never taken from upstream, including on creation: the record
    # starts with it empty, for curators to fill in.
    decisions: list[FieldDecision] = []
    fields: dict[str, Value] = {}
    for f, t in theirs.fields.items():
        value, decision = (None, Decision.PINNED) if f in pinned else (t, Decision.CREATED)
        fields[f] = value
        decisions.append(FieldDecision(f, None, None, t, value, decision))
    _ensure_collections(fields, decisions, collections)
    resources = tuple(ResourceDecision(k, Action.ADD) for k in theirs.resources)
    result = Record(fields=fields, resources=theirs.resources, extras=theirs.extras)
    changes: dict[str, Any] = {f: v for f, v in fields.items() if v is not None}
    changes["resources"] = dict(theirs.resources)
    changes["extras"] = dict(theirs.extras)
    return Plan(Mode.CREATE, tuple(decisions), resources, result, changes)


def _cold_start(ours: Record, theirs: Record) -> Plan:
    decisions = tuple(
        FieldDecision(f, None, ours.fields.get(f), t, ours.fields.get(f), Decision.ADOPTED)
        for f, t in theirs.fields.items()
    )
    # Upstream resources missing from the portal are recorded (as ADD decisions) for the
    # seed report, but not applied: cold start changes nothing.
    resources = tuple(
        ResourceDecision(k, Action.ADD if k not in ours.resources else Action.MERGE)
        for k in dict.fromkeys([*ours.resources, *theirs.resources])
        if k in theirs.resources
    )
    result = Record(fields=_ours_fields(ours, theirs), resources=ours.resources, extras=ours.extras)
    return Plan(Mode.COLD_START, decisions, resources, result)


def _seed(
    ours: Record,
    theirs: Record,
    seed: SeedDecisions,
    pinned: frozenset[str],
    retired_extras: frozenset[str],
    collections: frozenset[str],
) -> Plan:
    decisions: list[FieldDecision] = []
    fields: dict[str, Value] = {}
    for f, t in theirs.fields.items():
        o = ours.fields.get(f)
        if f in pinned:
            value, decision = o, Decision.PINNED
        elif f in seed.take_upstream:
            value, decision = t, Decision.SEED_TAKE
        else:
            value, decision = o, Decision.SEED_KEEP
        fields[f] = value
        decisions.append(FieldDecision(f, None, o, t, value, decision))
    _ensure_collections(fields, decisions, collections)

    # Nothing is removed without a base; only approved upstream additions are added.
    resources: dict[str, Resource] = dict(ours.resources)
    resource_decisions: list[ResourceDecision] = []
    for key, resource in theirs.resources.items():
        if key in ours.resources:
            resource_decisions.append(ResourceDecision(key, Action.MERGE))
        elif key in seed.add_resources:
            resources[key] = resource
            resource_decisions.append(ResourceDecision(key, Action.ADD))

    extras = _merge_extras({}, ours.extras, theirs.extras, retired_extras)
    result = Record(fields=fields, resources=resources, extras=extras)
    return Plan(
        Mode.SEED, tuple(decisions), tuple(resource_decisions), result, _changes(ours, result)
    )


def _normal(
    base: Record,
    ours: Record,
    theirs: Record,
    pinned: frozenset[str],
    retired_extras: frozenset[str],
    collections: frozenset[str],
) -> Plan:
    decisions: list[FieldDecision] = []
    fields: dict[str, Value] = {}
    for f, t in theirs.fields.items():
        b, o = base.fields.get(f), ours.fields.get(f)
        if f in pinned:
            value, decision = o, Decision.PINNED
        else:
            value, decision = three_way(b, o, t)
        fields[f] = value
        decisions.append(FieldDecision(f, b, o, t, value, decision))
    _ensure_collections(fields, decisions, collections)

    resource_fields = _resource_fields(base, ours, theirs)
    resources, resource_decisions = merge_resources(
        base.resources, ours.resources, theirs.resources, resource_fields
    )
    extras = _merge_extras(base.extras, ours.extras, theirs.extras, retired_extras)
    result = Record(fields=fields, resources=resources, extras=extras)
    return Plan(Mode.NORMAL, tuple(decisions), resource_decisions, result, _changes(ours, result))


# --- Helpers -----------------------------------------------------------------------------


def _ensure_collections(
    fields: dict[str, Value], decisions: list[FieldDecision], collections: frozenset[str]
) -> None:
    """Add the configured collections to `groups`, keeping every collection already there."""
    if not collections:
        return
    current = fields.get("groups")
    merged = tuple(sorted(set(current or ()) | collections))
    if merged == current:
        return
    fields["groups"] = merged
    for i, d in enumerate(decisions):
        if d.field == "groups":
            decisions[i] = FieldDecision(
                d.field, d.base, d.ours, d.theirs, merged, Decision.ENSURED
            )


def _merge_extras(
    base: Mapping[str, str],
    ours: Mapping[str, str],
    theirs: Mapping[str, str],
    retired: frozenset[str],
) -> dict[str, str]:
    """Extras upstream sends (provenance such as `Source URL`, `Category`) are
    upstream-authoritative. Every other key belongs to curators and is kept."""
    result = dict(ours)
    for key in base.keys() - theirs.keys():
        result.pop(key, None)  # upstream stopped sending it
    result.update(theirs)
    for key in retired:
        result.pop(key, None)
    return result


def _changes(ours: Record, result: Record) -> dict[str, Any]:
    changes: dict[str, Any] = {f: v for f, v in result.fields.items() if v != ours.fields.get(f)}
    if result.resources != ours.resources:
        changes["resources"] = dict(result.resources)
    if result.extras != ours.extras:
        changes["extras"] = dict(result.extras)
    return changes


def _ours_fields(ours: Record, theirs: Record) -> dict[str, Value]:
    return {f: ours.fields.get(f) for f in theirs.fields}


def _resource_fields(*records: Record) -> Iterable[str]:
    names: dict[str, None] = {}
    for record in records:
        for resource in record.resources.values():
            names.update(dict.fromkeys(resource.fields))
    return names
