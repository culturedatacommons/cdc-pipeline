"""Checks before soft-deleting the May 2026 duplicates.

A duplicate is safe to delete only if it holds nothing the canonical record lacks. Its
other differences are older upstream values, frozen there by the old harvester, and lose
nothing. Resources are different: a curator uploaded a file to one duplicate, and
deleting it would lose the only link to that file. So a duplicate with a resource the
canonical record doesn't have is refused until the resource has been copied over.

A resource counts as present if the canonical record has one with the same resource key
(upstream files, whose URLs are stable) or the same name (uploaded files: re-uploading a
file to another record gives it a new URL, so only its name carries over).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from harvester.identity import source_url_of
from harvester.merge.normalize import keyed_resources


@dataclass(frozen=True)
class RetireCheck:
    slug: str
    duplicate_name: str
    problems: tuple[str, ...]
    already_retired: bool = False

    @property
    def safe(self) -> bool:
        """Safe to soft-delete now. An already retired duplicate needs nothing more."""
        return not self.problems and not self.already_retired


def check_duplicate(
    slug: str,
    *,
    expected_name: str,
    expected_source_url: str | None,
    duplicate: Mapping[str, Any] | None,
    canonical: Mapping[str, Any] | None,
    resource_key: Callable[[str], str],
) -> RetireCheck:
    problems: list[str] = []
    if duplicate is None:
        return RetireCheck(slug, expected_name, ("not found",))
    if duplicate.get("state") == "deleted":
        return RetireCheck(slug, expected_name, (), already_retired=True)
    if canonical is None:
        problems.append("the canonical record wasn't found; refusing to delete its duplicate")
    if duplicate.get("name") != expected_name:
        problems.append(f"name is {duplicate.get('name')!r}, expected {expected_name!r}")
    source_url = source_url_of(duplicate)
    if expected_source_url and source_url != expected_source_url.rstrip("/"):
        problems.append(f"Source URL is {source_url!r}, expected {expected_source_url!r}")
    if canonical is not None:
        kept = keyed_resources(canonical, resource_key)
        kept_names = {_name(r) for r in kept.values()} - {""}
        for key, resource in keyed_resources(duplicate, resource_key).items():
            if key not in kept and _name(resource) not in kept_names:
                problems.append(
                    f"has a resource the canonical record lacks: {resource.get('name')!r} "
                    f"({resource.get('url')}); copy it over first"
                )
    return RetireCheck(slug, expected_name, tuple(problems))


def _name(resource: Mapping[str, Any]) -> str:
    return str(resource.get("name") or "").strip().casefold()
