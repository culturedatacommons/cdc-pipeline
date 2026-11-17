"""Merge the resource list three ways (design §6.4).

"On the portal but not upstream" is ambiguous on its own: upstream may have removed it, or
a curator may have added it. Only base can tell them apart, so membership is decided from
all three sides, and fields of resources present on both sides are merged like any other
field.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum

from harvester.merge.normalize import Resource
from harvester.merge.three_way import FieldDecision, three_way


class Action(StrEnum):
    ADD = "add"  # added upstream
    REMOVE = "remove"  # removed upstream; points at data that no longer exists
    KEEP = "keep"  # added by a curator
    LEAVE_REMOVED = "leave_removed"  # removed by a curator
    MERGE = "merge"  # on both sides; fields merged
    GONE = "gone"  # removed on both sides


@dataclass(frozen=True)
class ResourceDecision:
    key: str
    action: Action
    fields: tuple[FieldDecision, ...] = ()


def merge_resources(
    base: Mapping[str, Resource],
    ours: Mapping[str, Resource],
    theirs: Mapping[str, Resource],
    fields: Iterable[str],
) -> tuple[dict[str, Resource], tuple[ResourceDecision, ...]]:
    fields = tuple(fields)
    result: dict[str, Resource] = {}
    decisions: list[ResourceDecision] = []

    # Ours first, then upstream additions, so the portal's ordering is kept.
    keys = [*ours, *(k for k in theirs if k not in ours), *(k for k in base if k not in ours)]
    for key in dict.fromkeys(keys):
        in_base, in_ours, in_theirs = key in base, key in ours, key in theirs
        if in_ours and in_theirs:
            resource, field_decisions = _merge_fields(base.get(key), ours[key], theirs[key], fields)
            result[key] = resource
            decisions.append(ResourceDecision(key, Action.MERGE, field_decisions))
        elif in_theirs and not in_base:
            result[key] = theirs[key]
            decisions.append(ResourceDecision(key, Action.ADD))
        elif in_theirs:  # in base, not ours
            decisions.append(ResourceDecision(key, Action.LEAVE_REMOVED))
        elif in_ours and in_base:  # not theirs
            decisions.append(ResourceDecision(key, Action.REMOVE))
        elif in_ours:
            result[key] = ours[key]
            decisions.append(ResourceDecision(key, Action.KEEP))
        else:  # base only
            decisions.append(ResourceDecision(key, Action.GONE))
    return result, tuple(decisions)


def _merge_fields(
    base: Resource | None, ours: Resource, theirs: Resource, fields: tuple[str, ...]
) -> tuple[Resource, tuple[FieldDecision, ...]]:
    merged: dict[str, str | None] = {}
    decisions: list[FieldDecision] = []
    for field in fields:
        b = base.fields.get(field) if base else None
        o, t = ours.fields.get(field), theirs.fields.get(field)
        value, decision = three_way(b, o, t)
        merged[field] = value
        decisions.append(FieldDecision(field, b, o, t, value, decision))
    # The URL is upstream-authoritative. Keys can match while URLs differ (e.g. Socrata's
    # ?filename= changes), and the new URL is the one that works.
    return Resource(url=theirs.url, fields=merged), tuple(decisions)
