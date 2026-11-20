"""PortalJS Cloud target: a CKAN action API.

Two write modes, set by `target.write_mode` in datasets.yml:

- `patch`: `package_patch` with only the changed fields.
- `update`: read the live record, apply the changed fields, and send the whole record with
  `package_update`. Same result, but a curator edit saved between the read and the write
  is overwritten. This is the fallback if PortalJS doesn't support `package_patch`.

The mode is never switched automatically, so a change in how records are written is
always a reviewed config change.

Test mode exists because PortalJS has no sandbox: tests that write run against the live
organization. In test mode the connector only creates private records named
`{org}--zz-test-...`, and refuses to write to or delete any record without that prefix,
checking the live record's name before every write.

Uploads (checked live 2026-11-19): `resource_create` or `resource_upload` returns a
presigned URL and an `object_key`. The file is PUT to the presigned URL, and then the
resource's `url` must be set to the public copy, or it stays empty. Every upload gets a
new key, so a re-uploaded file has a new URL while the resource id stays the same. Old
files stay downloadable. Files are public even when their record is private.
"""

from __future__ import annotations

import mimetypes
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal, cast

import httpx

from harvester.config import Target
from harvester.http import HttpError, get_json
from harvester.merge.normalize import NAME_LIST_FIELDS, ResourceKey, keyed_resources
from harvester.merge.plan import Plan

LAST_UPDATED_EXTRA = "Last Updated From Source"
# The old harvester's timestamp, removed from records as they're next written.
RETIRED_EXTRAS = frozenset({"Last Harvested At"})
TEST_PREFIX = "zz-test-"
# Where PortalJS Cloud serves uploaded files: this host plus the upload's `object_key`.
# The upload response gives no public URL, so this is the one fact taken from observation.
UPLOAD_HOST = "https://blob.datopian.com/"


def upload_key(url: str) -> str:
    """Resource key for files uploaded to the portal: the CKAN resource id in the URL.

    A re-upload keeps the resource id but gets a new URL, and a curator can rename the
    resource, so neither the URL nor the name would match across runs (design §14.12).
    Any other URL is its own key.
    """
    prefix = UPLOAD_HOST + "resources/"
    return "upload:" + url[len(prefix) :].split("/", 1)[0] if url.startswith(prefix) else url


class PortalError(Exception):
    def __init__(self, action: str, status: int, error: Any) -> None:
        super().__init__(f"{action} failed (HTTP {status}): {error}")
        self.action = action
        self.status = status
        self.error = error


class ProtectedRecordError(Exception):
    """A write in test mode that would touch a record outside the test prefix."""


@dataclass(frozen=True)
class Write:
    action: str
    payload: Mapping[str, Any]
    result: Mapping[str, Any] | None  # None in a dry run


class PortalJS:
    def __init__(
        self,
        client: httpx.Client,
        *,
        url: str,
        org: str,
        api_key: str | None,
        write_mode: Literal["patch", "update"] = "patch",
        test_mode: bool = False,
        dry_run: bool = False,
    ) -> None:
        self._client = client
        self._base = f"{url.rstrip('/')}/api/3/action"
        self._headers = {"Authorization": api_key} if api_key else {}
        self.org = org
        self.write_mode = write_mode
        self.test_mode = test_mode
        self.dry_run = dry_run

    @classmethod
    def from_config(
        cls,
        client: httpx.Client,
        target: Target,
        *,
        api_key: str | None,
        test_mode: bool = False,
        dry_run: bool = False,
    ) -> PortalJS:
        return cls(
            client,
            url=target.url,
            org=target.org,
            api_key=api_key,
            write_mode=target.write_mode,
            test_mode=test_mode,
            dry_run=dry_run,
        )

    @property
    def test_name_prefix(self) -> str:
        return f"{self.org}--{TEST_PREFIX}"

    # --- Reads ---------------------------------------------------------------------------

    def get(self, id_or_name: str, *, include_deleted: bool = False) -> dict[str, Any] | None:
        """The live record, or None if there's no such record. A soft-deleted record counts
        as absent unless `include_deleted`; seeing one needs an API key with access."""
        try:
            body = get_json(
                self._client,
                f"{self._base}/package_show",
                headers=self._headers,
                params={"id": id_or_name},
            )
        except HttpError as error:
            if error.status == 404:
                return None
            raise
        record = cast(dict[str, Any], body["result"])
        if record.get("state") == "deleted" and not include_deleted:
            return None
        return record

    def org_records(self) -> list[dict[str, Any]]:
        """Every record in the org that this key can see, private ones included."""
        records: list[dict[str, Any]] = []
        while True:
            body = get_json(
                self._client,
                f"{self._base}/package_search",
                headers=self._headers,
                params={
                    "fq": f"organization:{self.org}",
                    "rows": "100",
                    "start": str(len(records)),
                    "include_private": "true",
                    # A fixed order, so a record updated while paging can't shift the
                    # offsets and be skipped.
                    "sort": "id asc",
                },
            )
            result = cast(dict[str, Any], body["result"])
            batch = cast(list[dict[str, Any]], result["results"])
            records += batch
            if not batch or len(records) >= int(result["count"]):
                return records

    # --- Writes --------------------------------------------------------------------------

    def create(self, package: Mapping[str, Any]) -> Write:
        """Create a record, in `package["owner_org"]` if given, otherwise in the target org.

        A soft-deleted record still holds its name in CKAN, so creating a record with that
        name fails with a `PortalError` ("URL already in use") rather than reusing it.
        """
        payload = {"owner_org": self.org, **package}
        if self.test_mode:
            if not str(payload.get("name", "")).startswith(self.test_name_prefix):
                raise ProtectedRecordError(
                    f"test mode only creates records named {self.test_name_prefix}..."
                )
            payload["private"] = True
        return self._post("package_create", payload)

    def write(self, record_id: str, payload: Mapping[str, Any]) -> Write:
        """Apply `payload` (from `build_payload`) to an existing record."""
        live = self._guard(record_id)
        payload = {**payload, "id": record_id}
        if self.test_mode:
            payload["private"] = True  # a test record must never become public
        if self.write_mode == "patch":
            return self._post("package_patch", payload)
        live = live or self.get(record_id)
        if live is None:
            raise PortalError("package_update", 404, f"record {record_id} not found")
        return self._post("package_update", {**live, **payload})

    def delete(self, record_id: str) -> Write:
        """Soft delete: CKAN sets state=deleted, and a sysadmin can restore it."""
        self._guard(record_id)
        return self._post("package_delete", {"id": record_id})

    def upload(
        self,
        record_id: str,
        content: bytes,
        *,
        filename: str,
        name: str,
        format: str,
        resource_id: str | None = None,
    ) -> Write:
        """Upload a file as a resource of `record_id` and point the resource at it.

        Without `resource_id` a new resource is created; with it, that resource's file is
        replaced in place (same id, new URL). Returns the final `resource_patch`, whose
        result is the resource with its new `url`.
        """
        live = self._guard(record_id)
        on_record = {r.get("id") for r in (live or {}).get("resources") or ()}
        if live is not None and resource_id is not None and resource_id not in on_record:
            raise ProtectedRecordError(f"resource {resource_id} isn't on {live['name']}")
        if self.dry_run:
            payload = {"id": resource_id, "package_id": record_id, "filename": filename}
            return Write("resource_upload", payload, None)

        if resource_id is None:
            start = self._post(
                "resource_create",
                {"package_id": record_id, "name": name, "format": format, "filename": filename},
            )
        else:
            start = self._post("resource_upload", {"id": resource_id, "filename": filename})
        result = start.result or {}
        resource_id = cast(str, result.get("id") or resource_id)
        content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"
        # No API key here: the presigned URL carries its own signature, and the key
        # shouldn't be sent to the storage host.
        response = self._client.put(
            cast(str, result["presigned_url"]),
            content=content,
            headers={"Content-Type": content_type},
        )
        if response.is_error:
            raise PortalError("upload PUT", response.status_code, response.text[:500])
        return self._post(
            "resource_patch",
            {"id": resource_id, "url": UPLOAD_HOST + cast(str, result["object_key"])},
        )

    def _guard(self, record_id: str) -> dict[str, Any] | None:
        """In test mode, refuse any record without the test prefix.

        Returns the live record it read, so callers needn't read it again; outside test
        mode it reads nothing and returns None.
        """
        if not self.test_mode:
            return None
        live = self.get(record_id)
        if live is None or not str(live.get("name", "")).startswith(self.test_name_prefix):
            name = live.get("name") if live else "a missing record"
            raise ProtectedRecordError(f"test mode refuses to touch {name}")
        return live

    def _post(self, action: str, payload: Mapping[str, Any]) -> Write:
        if self.dry_run:
            return Write(action, payload, None)
        response = self._client.post(f"{self._base}/{action}", json=payload, headers=self._headers)
        try:
            body = cast(dict[str, Any], response.json())
        except ValueError:
            body = {"success": False, "error": response.text[:500]}
        if response.is_error or not body.get("success"):
            raise PortalError(action, response.status_code, body.get("error"))
        return Write(action, payload, cast(Mapping[str, Any], body.get("result") or {}))


def build_payload(
    plan: Plan,
    *,
    ours_raw: Mapping[str, Any] | None,
    resource_key: ResourceKey,
    updated_at: str,
) -> dict[str, Any]:
    """Turn a plan's normalized changes into a CKAN payload.

    - A cleared field is sent as "", because CKAN ignores null and would keep the old value.
    - Resources keep their CKAN `id` and every live field the merge doesn't govern (such as
      `url_type` on uploaded files). Without the id, CKAN would delete and recreate them.
    - Extras are sent on every write, whole, with the write timestamp: CKAN replaces the
      list whole, and the timestamp lives in it.
    """
    if plan.is_empty:
        raise ValueError("an empty plan has nothing to write")
    payload: dict[str, Any] = {}
    for field, value in plan.changes.items():
        if field in ("resources", "extras"):
            continue
        if field in NAME_LIST_FIELDS:
            payload[field] = [{"name": name} for name in cast(tuple[str, ...], value or ())]
        else:
            payload[field] = "" if value is None else value

    if "resources" in plan.changes:
        live = keyed_resources(ours_raw or {}, resource_key)
        resources: list[dict[str, Any]] = []
        for key, resource in plan.result.resources.items():
            merged = dict(live.get(key, {}))
            merged["url"] = resource.url
            for name, value in resource.fields.items():
                if value is not None:
                    merged[name] = value
                elif name in merged:
                    merged[name] = ""
            resources.append(merged)
        payload["resources"] = resources

    extras = {**plan.result.extras, LAST_UPDATED_EXTRA: updated_at}
    payload["extras"] = [{"key": key, "value": value} for key, value in extras.items()]
    return payload
