from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from harvester.config import AirtableSource
from harvester.data.tables import rows_hash
from harvester.http import HttpError
from harvester.sources.airtable import fetch_rows

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "airtable"
FIELDS = ("Org Name", "Venue Spaces", "Founded", "Website", "Latitude", "Longitude")
SOURCE = AirtableSource(
    type="airtable",
    base="appAAAAAAAAAAAAAA",
    table="tblBBBBBBBBBBBBBB",
    view="main",
    filter="{Approved}=TRUE()",
    fields=FIELDS,
)


def page(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"{name}.json").read_text())


class FakeAirtable:
    """Serves page1, then page2 when asked for page1's offset."""

    def __init__(self, pages: dict[str | None, Any] | None = None) -> None:
        self.pages = pages or {None: page("page1"), "itrPAGE2/recAAAAAAAAAAAAA1": page("page2")}
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        body = self.pages[request.url.params.get("offset")]
        return body if isinstance(body, httpx.Response) else httpx.Response(200, json=body)


def fetch(fake: FakeAirtable, source: AirtableSource = SOURCE) -> list[dict[str, Any]]:
    with httpx.Client(transport=httpx.MockTransport(fake)) as client:
        return fetch_rows(client, source, token="pat-secret")


def test_pages_are_followed_and_the_query_is_sent() -> None:
    fake = FakeAirtable()
    fetch(fake)
    first, second = fake.requests
    assert first.url.path == "/v0/appAAAAAAAAAAAAAA/tblBBBBBBBBBBBBBB"
    assert first.headers["Authorization"] == "Bearer pat-secret"
    assert first.url.params.get_list("fields[]") == list(FIELDS)
    assert first.url.params["view"] == "main"
    assert first.url.params["filterByFormula"] == "{Approved}=TRUE()"
    assert first.url.params["pageSize"] == "100"
    assert "offset" not in first.url.params
    assert second.url.params["offset"] == "itrPAGE2/recAAAAAAAAAAAAA1"
    assert second.url.params.get_list("fields[]") == list(FIELDS)  # every page keeps the allowlist


def test_rows_are_flat_complete_and_sorted_by_record_id() -> None:
    rows = fetch(FakeAirtable())
    assert [r["airtable_id"] for r in rows] == [
        "recAAAAAAAAAAAAA1",
        "recMMMMMMMMMMMMM3",
        "recZZZZZZZZZZZZZ2",
    ]
    assert all(set(r) == {"airtable_id", *FIELDS} for r in rows)
    garden, studio, center = rows
    assert garden["Venue Spaces"] is None  # Airtable omits empty fields
    assert garden["Website"] == "https://example.org"
    assert studio["Venue Spaces"] == "Studio"
    assert center["Venue Spaces"] == "Gallery; Theater"
    assert center["Founded"] == 1979
    assert center["Latitude"] == 40.7


def test_optional_params_are_left_out_when_unset() -> None:
    fake = FakeAirtable()
    fetch(fake, SOURCE.model_copy(update={"view": None, "filter": None}))
    assert "view" not in fake.requests[0].url.params
    assert "filterByFormula" not in fake.requests[0].url.params


@pytest.mark.parametrize(
    "value",
    [
        [{"id": "att1", "url": "https://dl.airtable.com/x.jpg", "filename": "x.jpg"}],
        {"id": "usr1", "email": "someone@example.org", "name": "Someone"},
    ],
)
def test_object_fields_are_refused_by_name(value: Any) -> None:
    body = {"records": [{"id": "rec1", "fields": {"Org Name": "X", "Website": value}}]}
    with pytest.raises(ValueError, match="'Website'"):
        fetch(FakeAirtable({None: body}))


def test_unknown_field_name_raises() -> None:
    error = httpx.Response(
        422, json={"error": {"type": "UNKNOWN_FIELD_NAME", "message": 'Unknown field name: "X"'}}
    )
    with pytest.raises(HttpError) as raised:
        fetch(FakeAirtable({None: error}))
    assert raised.value.status == 422


def test_row_hash_ignores_view_order_but_sees_any_edit() -> None:
    rows = fetch(FakeAirtable())
    reordered = {None: {**page("page1")}, "itrPAGE2/recAAAAAAAAAAAAA1": page("page2")}
    reordered[None]["records"] = list(reversed(reordered[None]["records"]))
    assert rows_hash(fetch(FakeAirtable(reordered))) == rows_hash(rows)

    edited = [dict(r) for r in rows]
    edited[0]["Website"] = "https://example.org/new"
    assert rows_hash(edited) != rows_hash(rows)
