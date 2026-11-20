"""Airtable source: a table's rows, read with a personal access token.

Input only. Airtable has no catalog metadata. A derived entry's `metadata:` describes
the published dataset instead. Only the fields in `source.fields` are requested, and Airtable
answers an unknown field name (say, after a rename) with a 422, which `get_json` raises
as `HttpError`. So a renamed field stops the run instead of quietly dropping out.

Column names stay as Airtable spells them. The table loader converts them to
snake_case.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, cast

import httpx

from harvester.config import AirtableSource
from harvester.http import get_json

API = "https://api.airtable.com/v0"
ID_COLUMN = "airtable_id"
PAGE_SIZE = "100"  # Airtable's maximum


def fetch_rows(client: httpx.Client, source: AirtableSource, *, token: str) -> list[dict[str, Any]]:
    """Every record the view and filter select, as flat rows sorted by record id.

    Each row has `airtable_id` plus every listed field. A field Airtable left out of a
    record (it omits empty ones) is None.
    """
    params: list[tuple[str, str]] = [("pageSize", PAGE_SIZE)]
    params += [("fields[]", name) for name in source.fields]
    if source.view:
        params.append(("view", source.view))
    if source.filter:
        params.append(("filterByFormula", source.filter))

    records: list[Mapping[str, Any]] = []
    offset: str | None = None
    while True:
        page = get_json(
            client,
            f"{API}/{source.base}/{source.table}",
            headers={"Authorization": f"Bearer {token}"},
            params=httpx.QueryParams([*params, *([("offset", offset)] if offset else [])]),
        )
        records += cast(list[Mapping[str, Any]], page.get("records") or [])
        offset = page.get("offset")
        if not offset:
            break

    rows = [_row(record, source.fields) for record in records]
    # Sorting keeps a reordered Airtable view from reading as a change.
    return sorted(rows, key=lambda row: row[ID_COLUMN])


def _row(record: Mapping[str, Any], names: Sequence[str]) -> dict[str, Any]:
    fields = cast(Mapping[str, Any], record.get("fields") or {})
    row: dict[str, Any] = {ID_COLUMN: record["id"]}
    for name in names:
        row[name] = _flatten(name, fields.get(name))
    return row


def _flatten(name: str, value: Any) -> Any:
    """Scalars pass through. Lists of scalars (multiple selects, lookups) are joined.

    Objects (attachments, collaborators, buttons) are refused. They can carry people's
    emails, and attachment URLs expire within hours. Neither belongs in a published
    file. Failing names the field, and it gets removed from `fields:` on purpose.
    """
    if isinstance(value, list):
        items = cast(list[Any], value)
        if any(isinstance(item, (dict, list)) for item in items):
            raise ValueError(f"Airtable field {name!r} holds objects; remove it from `fields:`")
        return "; ".join(str(item) for item in items)
    if isinstance(value, dict):
        raise ValueError(f"Airtable field {name!r} holds an object; remove it from `fields:`")
    return value
