from __future__ import annotations

from typing import Any, cast

from merge_helpers import rec

from harvester.merge.plan import build_plan
from harvester.preview import PreviewRow, ReadOnlyStore, markdown


class RecordingStore:
    """Fails the test if anything but a read reaches it."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def __getattr__(self, name: str) -> Any:
        def call(*args: Any, **kwargs: Any) -> Any:
            self.calls.append(name)
            return None

        return call


def test_read_only_store_drops_every_write() -> None:
    inner = RecordingStore()
    store = ReadOnlyStore(cast(Any, inner))
    plan = build_plan(base=None, ours=rec(), theirs=rec())
    store.bind("s", "id", "run")
    store.record_fetch("s", "run", http_status=200, duration_ms=1, payload={})
    store.advance_snapshot("s", "run", rec())
    store.record_decisions("s", "run", plan, dry_run=True)
    store.save_source_status("s", cast(Any, None))
    assert inner.calls == []
    store.binding("s")
    store.latest_snapshot("s")
    assert inner.calls == ["binding", "latest_snapshot"]


def test_markdown_lists_changes_conflicts_and_problems() -> None:
    text = markdown(
        [
            PreviewRow("a", mode="normal", changes=("extras", "title"), conflicts=("notes",)),
            PreviewRow("b", mode="cold_start"),
            PreviewRow("c", problem="source answered 404"),
        ]
    )
    assert "| `a` | normal | `extras`, `title` | `notes` |" in text
    assert "| `b` | cold_start | nothing |  |" in text
    assert "| `c` | ⚠️ | source answered 404 | |" in text
