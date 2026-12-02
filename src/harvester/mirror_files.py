"""Copying a mirror's files onto the portal. The portal then links to nothing outside. No
Dagster here.

Upstream lists a mirror's files: its CSV export and its attachments, such as data
dictionaries. Sync first adds each one to the record as a link to the source. After each
sync, `copy_files` downloads every file and, when its bytes or file name changed since the
last copy, uploads it in place of that resource. The resource keeps its id, name, and
description, and gets a new URL. Portal visitors then download the portal's copy, not the
source's.

The copies are recorded as a published build with no inputs. Its resources map each file's
source resource key to `{"id", "url", "sha256", "source", "filename"}`.
`steps.fetch_upstream` reads them back, and later syncs keep each resource pointed at its
copy.

A resource a curator deleted stays deleted. Its entry stays recorded, and the merge keeps
reading it as removed.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol, cast
from urllib.parse import parse_qs, urlsplit

import httpx

from harvester.config import MirrorEntry, SocrataSource
from harvester.data.build import Build, Publication
from harvester.http import HttpError
from harvester.sources import socrata
from harvester.steps import Run, StepError, Upstream, resource_key_for
from harvester.targets.portaljs import PortalError, PortalJS


class FilesStore(Protocol):
    def binding(self, slug: str) -> str | None: ...
    def current_publication(self, slug: str) -> Publication | None: ...
    def add_build(self, build: Build, run_id: str) -> None: ...
    def mark_published(
        self, slug: str, fingerprint: str, resources: Mapping[str, Mapping[str, str]]
    ) -> None: ...


class CopyAction(StrEnum):
    UPLOADED = "uploaded"
    DRY_RUN = "dry_run"  # would have uploaded
    UNCHANGED = "unchanged"
    SKIPPED = "skipped"
    FAILED = "failed"


@dataclass(frozen=True)
class FileCopy:
    key: str  # the source resource key
    action: CopyAction
    detail: str = ""  # the new URL, or why it was skipped or failed


def copy_files(
    run: Run,
    upstream: Upstream,
    *,
    http: httpx.Client,
    portal: PortalJS,
    store: FilesStore,
    app_token: str | None,
) -> list[FileCopy]:
    """Copy each file that changed, and record every successful upload.

    A file that fails is reported and doesn't stop the others. The caller fails the run
    after committing what succeeded. Rolling back would strand an uploaded copy that
    nothing recorded.
    """
    entry = run.entry
    if not isinstance(entry, MirrorEntry) or not isinstance(entry.source, SocrataSource):
        raise StepError(f"{run.slug}: only Socrata mirrors copy files")
    record_id = store.binding(run.slug)
    record = portal.get(record_id) if record_id else None
    if record_id is None or record is None:
        return [FileCopy(key, CopyAction.SKIPPED, "no portal record yet") for key in upstream.files]

    on_record = {str(r["id"]): r for r in cast(list[dict[str, Any]], record.get("resources") or [])}
    key = resource_key_for(entry)
    linked = {key(str(r.get("url") or "")): r for r in on_record.values()}
    current = store.current_publication(run.slug)
    copies: dict[str, dict[str, str]] = {
        k: dict(v) for k, v in (current.resources if current else {}).items()
    }

    results: list[FileCopy] = []
    for source_key, source_url in upstream.files.items():
        earlier = copies.get(source_key)
        resource = on_record.get(earlier["id"]) if earlier else linked.get(source_key)
        if resource is None:
            # Copied before and deleted since, or a link removed before it was copied.
            results.append(FileCopy(source_key, CopyAction.SKIPPED, "not on the record"))
            continue
        try:
            content = socrata.fetch_file(http, source_url, app_token=app_token)
            if source_url.endswith("/rows.csv") and len(content.strip(b"\r\n").splitlines()) < 2:
                # A header and nothing else is far more likely a broken export than an
                # emptied dataset. Replacing real data with it would break every download.
                raise StepError("the CSV export has no rows")
            sha = hashlib.sha256(content).hexdigest()
            filename = _filename(run.slug, source_url, resource)
            # A rename with the same bytes is uploaded again, so the copy's name follows it.
            if (
                earlier
                and earlier.get("sha256") == sha
                and _copied_as(earlier, run.slug) == filename
            ):
                results.append(FileCopy(source_key, CopyAction.UNCHANGED))
                continue
            if run.dry_run:
                results.append(FileCopy(source_key, CopyAction.DRY_RUN))
                continue
            written = portal.upload(
                record_id,
                content,
                filename=filename,
                name=str(resource.get("name") or ""),
                format=str(resource.get("format") or ""),
                resource_id=str(resource["id"]),
            ).result
        except (HttpError, httpx.HTTPError, PortalError, StepError) as failure:
            results.append(FileCopy(source_key, CopyAction.FAILED, str(failure)))
            continue
        assert written is not None
        url = str(written["url"])
        copies[source_key] = {
            "id": str(resource["id"]),
            "url": url,
            "sha256": sha,
            "source": source_url,
            "filename": filename,
        }
        results.append(FileCopy(source_key, CopyAction.UPLOADED, url))

    if any(r.action is CopyAction.UPLOADED for r in results):
        fingerprint = hashlib.sha256(json.dumps(copies, sort_keys=True).encode()).hexdigest()
        store.add_build(Build(run.slug, fingerprint, "built", {}, (), None, None), run.run_id)
        store.mark_published(run.slug, fingerprint, copies)
    return results


def _copied_as(earlier: Mapping[str, str], slug: str) -> str | None:
    """The file name a copy was uploaded under, or None if it can't be known.

    Copies recorded before names were kept took theirs from the source URL when it has
    one. A blob attachment's came from the resource's name at the time, which may have
    changed since. None makes it upload once more and record its name.
    """
    return earlier.get("filename") or _source_filename(slug, earlier["source"])


def _filename(slug: str, source_url: str, resource: Mapping[str, Any]) -> str:
    """The CSV export is named after the dataset. An attachment keeps its own file name,
    from the source URL, or else from the resource's name, which sync keeps in step with
    upstream unless a curator renamed it."""
    return _source_filename(slug, source_url) or str(resource.get("name") or "attachment")


def _source_filename(slug: str, source_url: str) -> str | None:
    """The file name the source URL gives. A blob attachment's URL gives none."""
    if source_url.endswith("/rows.csv"):
        return f"{slug}.csv"
    named = parse_qs(urlsplit(source_url).query).get("filename")
    return named[0] if named else None
