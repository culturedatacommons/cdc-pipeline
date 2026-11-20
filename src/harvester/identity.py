"""Decide which portal record an entry writes to.

The old harvester found records by a name derived from the Socrata ID. When curators
renamed six records, it stopped finding them and created uncurated duplicates.
Here records are found by their CKAN id, which a rename doesn't change, and a name is only
used to create a new record, never to adopt an existing one.

Pure: the caller looks records up and passes in what it found.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, cast


def source_url_of(record: Mapping[str, Any] | None) -> str | None:
    """A portal record's `Source URL` extra, without a trailing slash, or None if absent.

    Every comparison of source URLs goes through this. They all agree on trailing
    slashes.
    """
    if record is None:
        return None
    extras = cast(list[Mapping[str, Any]], record.get("extras") or [])
    value = next((e.get("value") for e in extras if e.get("key") == "Source URL"), None)
    return str(value).rstrip("/") if value else None


@dataclass(frozen=True)
class PortalRecord:
    id: str
    name: str
    source_url: str | None  # the `Source URL` extra, if any


@dataclass(frozen=True)
class Bound:
    record_id: str
    new_binding: bool  # true if this run should store the binding


@dataclass(frozen=True)
class Create:
    name: str


@dataclass(frozen=True)
class Fail:
    reason: str


Identity = Bound | Create | Fail


def resolve_identity(
    *,
    binding_id: str | None,
    configured_id: str | None,
    create_name: str,
    expected_source_url: str | None,
    record_by_id: PortalRecord | None,
    record_by_name: PortalRecord | None,
) -> Identity:
    """
    binding_id: the id stored in `harvest.binding`, if any.
    configured_id: `portal.id` from datasets.yml, if any.
    record_by_id: the record fetched by `binding_id or configured_id`, if one was given.
    record_by_name: the record fetched by `create_name`. Only consulted when neither id
        is set.
    expected_source_url: what the record's `Source URL` extra must be. None skips the
        check (derived datasets have no single source).
    """
    if binding_id and configured_id and binding_id != configured_id:
        return Fail(
            f"stored binding {binding_id} disagrees with portal.id {configured_id} "
            "in datasets.yml; fix one of them"
        )

    wanted = binding_id or configured_id
    if wanted:
        if record_by_id is None or record_by_id.id != wanted:
            return Fail(f"bound record {wanted} doesn't exist on the portal")
        expected = expected_source_url.rstrip("/") if expected_source_url else None
        if expected is not None and record_by_id.source_url != expected:
            return Fail(
                f"record {record_by_id.name} has Source URL {record_by_id.source_url!r}, "
                f"expected {expected_source_url!r}"
            )
        return Bound(record_id=wanted, new_binding=binding_id is None)

    if record_by_name is not None:
        return Fail(
            f"no binding, and a record named {create_name} already exists. "
            "Set portal.id to adopt it deliberately; it is never adopted by name"
        )
    return Create(name=create_name)
