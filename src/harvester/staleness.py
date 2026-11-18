"""When a dataset that disappeared upstream gets marked stale.

A source that answers 403, 404, or 410 has probably removed the dataset, but sources also
have bad days. So a record is marked stale only after those answers have continued for 14
days. Timeouts, 5xx errors, rate limiting, and other errors say nothing about whether the
dataset exists: they neither start the 14 days nor reset them. A successful response
clears everything, including an existing stale mark.

The pipeline never deletes a stale record. Marking it adds a note on the portal and opens
an issue; curators decide what happens next.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

REMOVED_STATUSES = frozenset({403, 404, 410})
STALE_AFTER = timedelta(days=14)


@dataclass(frozen=True)
class SourceStatus:
    """One row of `harvest.source_status`."""

    last_status: int | None  # None: no HTTP response at all (timeout, connection error)
    last_checked_at: datetime
    failing_since: datetime | None  # start of the current run of removed-type answers
    marked_stale_at: datetime | None

    def due_for_stale_mark(self, now: datetime) -> bool:
        return (
            self.failing_since is not None
            and self.marked_stale_at is None
            and now - self.failing_since >= STALE_AFTER
        )


def next_status(previous: SourceStatus | None, status: int | None, now: datetime) -> SourceStatus:
    """The status after one check that got `status` (None for no response)."""
    if status is not None and 200 <= status < 300:
        return SourceStatus(status, now, failing_since=None, marked_stale_at=None)
    failing_since = previous.failing_since if previous else None
    marked = previous.marked_stale_at if previous else None
    if status in REMOVED_STATUSES and failing_since is None:
        failing_since = now
    return SourceStatus(status, now, failing_since, marked)
