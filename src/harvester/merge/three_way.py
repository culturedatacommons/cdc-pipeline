"""Resolve one field from base, ours, and theirs."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any


class Decision(StrEnum):
    # Outcomes of a normal three-way merge.
    UNCHANGED = "unchanged"
    TAKE_THEIRS = "take_theirs"
    KEEP_OURS = "keep_ours"
    CONVERGED = "converged"
    CONFLICT = "conflict"
    PINNED = "pinned"
    # Outcomes when there is no snapshot yet: creating a record, adopting an existing one
    # unchanged, or applying reviewed seed decisions.
    CREATED = "created"
    ADOPTED = "adopted"
    SEED_KEEP = "seed_keep"
    SEED_TAKE = "seed_take"
    # Added to the collections listed in datasets.yml (only `groups`).
    ENSURED = "ensured"


@dataclass(frozen=True)
class FieldDecision:
    """One row of `harvest.merge_decision`."""

    field: str
    base: Any
    ours: Any
    theirs: Any
    result: Any
    decision: Decision


def three_way[T](base: T, ours: T, theirs: T) -> tuple[T, Decision]:
    """Inputs must already be normalized; equality is the only comparison."""
    if ours == base:
        return theirs, (Decision.UNCHANGED if theirs == base else Decision.TAKE_THEIRS)
    if theirs == base:
        return ours, Decision.KEEP_OURS
    if theirs == ours:
        return ours, Decision.CONVERGED
    return ours, Decision.CONFLICT
