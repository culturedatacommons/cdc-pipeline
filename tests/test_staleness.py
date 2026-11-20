from __future__ import annotations

from datetime import UTC, datetime, timedelta

from harvester.staleness import SourceStatus, next_status

DAY0 = datetime(2026, 11, 1, tzinfo=UTC)


def day(n: int) -> datetime:
    return DAY0 + timedelta(days=n)


def run(statuses: list[int | None]) -> SourceStatus:
    """Apply one check per day, starting on DAY0."""
    status: SourceStatus | None = None
    for n, code in enumerate(statuses):
        status = next_status(status, code, day(n))
    assert status is not None
    return status


def test_fourteen_days_of_404_is_due() -> None:
    status = run([404] * 15)  # days 0..14
    assert status.failing_since == day(0)
    assert status.due_for_stale_mark(day(14))
    assert not status.due_for_stale_mark(day(13))


def test_server_errors_and_timeouts_neither_start_nor_reset_the_clock() -> None:
    assert run([503, None, 429]).failing_since is None
    status = run([404, 503, None, 404])
    assert status.failing_since == day(0)


def test_a_success_clears_the_clock_and_any_stale_mark() -> None:
    marked = SourceStatus(404, day(14), failing_since=day(0), marked_stale_at=day(14))
    recovered = next_status(marked, 200, day(15))
    assert recovered.failing_since is None
    assert recovered.marked_stale_at is None


def test_an_existing_mark_is_kept_while_still_failing() -> None:
    marked = SourceStatus(404, day(14), failing_since=day(0), marked_stale_at=day(14))
    later = next_status(marked, 410, day(15))
    assert later.marked_stale_at == day(14)
    assert not later.due_for_stale_mark(day(30))  # already marked, and never marked twice


def test_other_client_errors_are_not_removal() -> None:
    """A 401 means our credentials are wrong, not that the dataset is gone."""
    assert run([401] * 20).failing_since is None
