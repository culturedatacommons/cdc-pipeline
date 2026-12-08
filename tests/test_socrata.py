from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from harvester.config import MirrorEntry, SocrataSource, load_config
from harvester.http import HttpError
from harvester.sources.socrata import fetch_file, fetch_metadata, map_view, resource_key

REPO = Path(__file__).resolve().parents[1]
FIXTURES = REPO / "tests" / "fixtures"
CONFIG = load_config(REPO / "datasets.yml")
# Baselines exist only for the datasets the old harvester mirrored. Datasets added since
# have no old output to match. Driven by the fixture files, not datasets.yml: adding a
# dataset doesn't need a baseline, and removing one doesn't drop its check.
GOLDEN = sorted(p.stem for p in (FIXTURES / "golden").glob("*.json"))
SOURCE = SocrataSource(type="socrata", url="https://data.example.org", id="abcd-1234")


def drop_none(value: Any) -> Any:
    """JSON.stringify drops undefined keys. Python keeps None. Compare without them."""
    if isinstance(value, dict):
        return {k: drop_none(v) for k, v in value.items() if v is not None}  # type: ignore[misc]
    if isinstance(value, list):
        return [drop_none(v) for v in value]  # type: ignore[misc]
    return value


@pytest.mark.parametrize("four_by_four", GOLDEN)
def test_mapping_matches_the_old_harvester(four_by_four: str) -> None:
    golden = json.loads((FIXTURES / "golden" / f"{four_by_four}.json").read_text())
    view = json.loads((FIXTURES / "socrata" / f"{four_by_four}.json").read_text())
    source = SocrataSource(type="socrata", url="https://data.cityofnewyork.us", id=four_by_four)
    entry = MirrorEntry(kind="mirror", slug="parity", source=source)

    # The deliberate differences, described in the module docstring.
    expected = {k: v for k, v in golden.items() if k not in {"name", "owner_org", "language"}}
    expected["extras"] = [e for e in golden["extras"] if e["key"] != "Last Harvested At"]
    if not view.get("columns"):
        expected["resources"] = [r for r in golden["resources"] if "/rows.csv" not in r["url"]]

    assert drop_none(map_view(view, source)) == expected
    # The name used if the record ever has to be created matches the old one.
    assert CONFIG.create_name(entry) == golden["name"]


def test_attachment_without_asset_id_uses_blob_url_and_filename_fallback() -> None:
    view = {
        "id": "abcd-1234",
        "name": "Dataset",
        "viewType": "blobby",
        "metadata": {"attachments": [{"blobId": "b1", "filename": "f.pdf"}]},
    }
    package = map_view(view, SOURCE)
    assert package["resources"] == [
        {"name": "f.pdf", "url": "https://data.example.org/api/assets/b1?download=true"}
    ]
    assert package["notes"] == "no description"
    assert "tags" not in package


def test_empty_attachment_name_is_kept() -> None:
    view = {
        "id": "abcd-1234",
        "metadata": {"attachments": [{"assetId": "a1", "filename": "f.pdf", "name": ""}]},
    }
    assert map_view(view, SOURCE)["resources"][0]["name"] == ""


def test_resource_key_ignores_the_filename_query() -> None:
    old = "https://d.org/api/views/abcd-1234/files/a1?filename=Old.xlsx"
    new = "https://d.org/api/views/abcd-1234/files/a1?filename=New.xlsx"
    replaced = "https://d.org/api/views/abcd-1234/files/a2?filename=New.xlsx"
    assert resource_key(old) == resource_key(new)
    assert resource_key(old) != resource_key(replaced)


def transport(responses: list[httpx.Response], seen: list[httpx.Request]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return responses.pop(0)

    return httpx.MockTransport(handler)


def test_fetch_sends_app_token_and_retries_rate_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_sleep(_: float) -> None:
        pass

    monkeypatch.setattr("harvester.http.time.sleep", no_sleep)
    seen: list[httpx.Request] = []
    responses = [httpx.Response(429), httpx.Response(200, json={"id": "abcd-1234"})]
    with httpx.Client(transport=transport(responses, seen)) as client:
        view = fetch_metadata(client, SOURCE, app_token="token")
    assert view == {"id": "abcd-1234"}
    assert len(seen) == 2
    assert str(seen[0].url) == "https://data.example.org/api/views/abcd-1234.json"
    assert seen[0].headers["X-App-Token"] == "token"


def test_fetch_reports_the_status_of_a_removed_dataset() -> None:
    seen: list[httpx.Request] = []
    with (
        httpx.Client(transport=transport([httpx.Response(404, text="gone")], seen)) as client,
        pytest.raises(HttpError) as raised,
    ):
        fetch_metadata(client, SOURCE)
    assert raised.value.status == 404
    assert len(seen) == 1  # a 404 isn't retried


def test_rows_come_from_the_soda3_query_not_the_retired_export() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, content=b"a,b\n1,2\n")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    url = "https://data.cityofnewyork.us/api/views/y6fv-k6p7/rows.csv"
    assert fetch_file(client, url, app_token="tok") == b"a,b\n1,2\n"
    [request] = requests
    assert request.method == "POST"
    assert str(request.url) == "https://data.cityofnewyork.us/api/v3/views/y6fv-k6p7/query.csv"
    assert json.loads(request.content) == {"query": "SELECT * ORDER BY :id", "includeSystem": False}
    assert request.headers["X-App-Token"] == "tok"


def test_attachments_are_downloaded_as_linked() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, content=b"xls")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    url = "https://data.cityofnewyork.us/api/views/y6fv-k6p7/files/abc?filename=d.xls"
    assert fetch_file(client, url) == b"xls"
    [request] = requests
    assert (request.method, str(request.url)) == ("GET", url)


def test_rows_query_retries_socrata_replica_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_sleep(_: float) -> None:
        pass

    monkeypatch.setattr("harvester.http.time.sleep", no_sleep)
    replica_error = httpx.Response(
        400, json={"code": "soql.query-coordinator.no-secondaries-for-all-datasets"}
    )
    responses = [replica_error, replica_error, httpx.Response(200, content=b"a\n1\n")]

    def handler(_: httpx.Request) -> httpx.Response:
        return responses.pop(0)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    url = "https://data.cityofnewyork.us/api/views/y6fv-k6p7/rows.csv"
    assert fetch_file(client, url, app_token="tok") == b"a\n1\n"


def test_other_bad_requests_are_not_retried() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(400, json={"code": "soql.parse-error"})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    url = "https://data.cityofnewyork.us/api/views/y6fv-k6p7/rows.csv"
    with pytest.raises(HttpError):
        fetch_file(client, url, app_token="tok")
    assert len(calls) == 1
