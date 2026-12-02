"""Socrata source: a view's metadata, mapped to a CKAN package, and its files.

`map_view` reproduces the old TypeScript harvester's `mapSourceDatasetToTarget`, and
tests/fixtures/golden holds that code's actual output to check against. It differs on
purpose in four ways:

- `language` is not set. The old code hardcoded "EN". Curators set it on the portal.
- No harvest timestamp. It's added when a write happens, since the mapping runs on every
  check and the timestamp would make every run look like a change.
- No `name` or `owner_org`. They only matter when creating a record and come from config.
  An existing record's name belongs to curators.
- No CSV export for a view without columns, such as a map. Its export is only blank
  lines.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast
from urllib.parse import urlsplit

import httpx

from harvester.config import SocrataSource
from harvester.http import get_bytes, get_json


def fetch_metadata(
    client: httpx.Client, source: SocrataSource, *, app_token: str | None = None
) -> dict[str, Any]:
    """`GET /api/views/{id}.json`. Raises `HttpError` with the status on failure, which
    is how a dataset removed upstream (404, 403, 410) is detected."""
    headers = {"X-App-Token": app_token} if app_token else {}
    return get_json(client, f"{_base(source)}/api/views/{source.id}.json", headers=headers)


def map_view(view: Mapping[str, Any], source: SocrataSource) -> dict[str, Any]:
    base = _base(source)
    view_id = view["id"]
    metadata = cast(Mapping[str, Any], view.get("metadata") or {})

    resources: list[dict[str, Any]] = []
    for attachment in cast(list[Mapping[str, Any]], metadata.get("attachments") or []):
        if attachment.get("assetId"):
            url = (
                f"{base}/api/views/{view_id}/files/{attachment['assetId']}"
                f"?filename={attachment.get('filename')}"
            )
        else:
            url = f"{base}/api/assets/{attachment.get('blobId')}?download=true"
        # The old code used `name ?? filename`: an empty name is kept, a missing one isn't.
        name = attachment.get("name")
        resources.append({"name": attachment.get("filename") if name is None else name, "url": url})
    if view.get("viewType") == "tabular" and view.get("columns"):
        resources.append({"name": view.get("name"), "url": f"{base}/api/views/{view_id}/rows.csv"})

    extras = [{"key": "Source URL", "value": source.source_url}]
    if view.get("category"):
        extras.append({"key": "Category", "value": view["category"]})

    owner = cast(Mapping[str, Any], view.get("owner") or {})
    package: dict[str, Any] = {
        "title": view.get("name"),
        "notes": view.get("description") or "no description",
        "author": owner.get("displayName"),
        "resources": resources,
        "extras": extras,
    }
    tags = view.get("tags")
    if tags is not None:
        package["tags"] = [{"name": tag} for tag in cast(list[str], tags)]
    return package


def fetch_file(client: httpx.Client, url: str, *, app_token: str | None = None) -> bytes:
    """A file the view links to: its CSV export or an attachment."""
    headers = {"X-App-Token": app_token} if app_token else {}
    return get_bytes(client, url, headers=headers)


def resource_key(url: str) -> str:
    """The URL without its query string.

    Attachment URLs end in `?filename=...`, which changes when the file is renamed. Keying
    on the path keeps the resource matched, and its curated description with it. A
    replaced attachment gets a new asset id in the path, and is treated as a new file.
    """
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}{parts.path}"


def _base(source: SocrataSource) -> str:
    return source.url.rstrip("/")
