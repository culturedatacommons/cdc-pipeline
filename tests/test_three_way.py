from __future__ import annotations

import pytest

from harvester.merge.three_way import Decision, three_way


@pytest.mark.parametrize(
    ("base", "ours", "theirs", "result", "decision"),
    [
        # §6.1 row 1: portal still holds what we last wrote -> take upstream.
        ("a", "a", "a", "a", Decision.UNCHANGED),
        ("a", "a", "b", "b", Decision.TAKE_THEIRS),
        # Row 2: curator edited, upstream unchanged -> keep the curator's value.
        ("a", "c", "a", "c", Decision.KEEP_OURS),
        # Row 3: both moved to the same value.
        ("a", "b", "b", "b", Decision.CONVERGED),
        # Row 4: both moved apart -> keep ours, report.
        ("a", "c", "b", "c", Decision.CONFLICT),
        # Clearing a field is a curator edit and sticks (the old merge refilled it, §2.3).
        ("a", None, "a", None, Decision.KEEP_OURS),
        # An upstream field that appears for the first time reaches an untouched portal.
        (None, None, "new", "new", Decision.TAKE_THEIRS),
    ],
)
def test_resolution_table(
    base: str | None, ours: str | None, theirs: str | None, result: str | None, decision: Decision
) -> None:
    assert three_way(base, ours, theirs) == (result, decision)


def test_name_lists_compare_as_values() -> None:
    assert three_way(("a", "b"), ("a", "b"), ("a", "b", "c")) == (
        ("a", "b", "c"),
        Decision.TAKE_THEIRS,
    )
