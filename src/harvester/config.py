"""Load and validate `datasets.yml`.

Everything the pipeline does is driven by this file, so validation is strict: a bad entry
fails here, before any network call, and unknown keys are rejected so a typo can't be
silently ignored. Rules that span entries (unique slugs, inputs that exist, no cycles)
live on `Config`, because no single entry can check them.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Annotated, Any, Literal, cast

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

SLUG_PATTERN = r"^[a-z0-9]+(?:-[a-z0-9]+)*$"
SOCRATA_ID_PATTERN = r"^[a-z0-9]{4}-[a-z0-9]{4}$"
AIRTABLE_BASE_PATTERN = r"^app[A-Za-z0-9]{14}$"
UUID_PATTERN = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
# CKAN dataset names: lowercase alphanumerics, '-' and '_', 2-100 characters.
CKAN_NAME_PATTERN = r"^[a-z0-9_-]{2,100}$"

Slug = Annotated[str, Field(pattern=SLUG_PATTERN)]
Uuid = Annotated[str, Field(pattern=UUID_PATTERN)]
CkanName = Annotated[str, Field(pattern=CKAN_NAME_PATTERN)]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Target(_Strict):
    type: Literal["portaljs-cloud"]
    url: str
    org: str
    # `update` is the fallback if PortalJS lacks package_patch. It is switched by hand in
    # a PR, never automatically, so a change in how records are written is reviewed.
    write_mode: Literal["patch", "update"] = "patch"


class MergeSettings(_Strict):
    fields: tuple[str, ...]
    pin: tuple[str, ...] = ()


class ResourceSettings(_Strict):
    key: Literal["source"] = "source"
    fields: tuple[str, ...] = ("name", "description", "format")


class Defaults(_Strict):
    merge: MergeSettings
    resources: ResourceSettings = ResourceSettings()
    # Portal collections (CKAN groups) every written record is kept in. See
    # `Config.collections_for`.
    collections: tuple[CkanName, ...] = ()


class MergeOverride(_Strict):
    pin: tuple[str, ...] = ()


# --- Sources -------------------------------------------------------------------------


class SocrataSource(_Strict):
    type: Literal["socrata"]
    url: str
    id: Annotated[str, Field(pattern=SOCRATA_ID_PATTERN)]

    @property
    def source_url(self) -> str:
        """The `Source URL` extra every Socrata mirror carries on the portal."""
        return f"{self.url.rstrip('/')}/d/{self.id}"


class PortalSource(_Strict):
    """A resource on our own portal, read as an input. Never written."""

    type: Literal["portal"]
    id: Uuid
    resource: str


class FileSource(_Strict):
    """A file over https://, on S3-compatible storage (s3://), or a path in this repo."""

    type: Literal["file"]
    url: str


class AirtableSource(_Strict):
    """An Airtable table, read with a token. Input only: Airtable has no catalog metadata.

    `fields` is required and is sent to Airtable as an allowlist, so fields that aren't
    listed (contact names, internal notes) are never fetched or stored.
    """

    type: Literal["airtable"]
    base: Annotated[str, Field(pattern=AIRTABLE_BASE_PATTERN)]
    table: str
    view: str | None = None
    filter: str | None = None
    fields: Annotated[tuple[str, ...], Field(min_length=1)]

    @model_validator(mode="after")
    def _unique_fields(self) -> AirtableSource:
        if len(set(self.fields)) != len(self.fields):
            raise ValueError("`fields` lists a field more than once")
        return self


MirrorSource = Annotated[SocrataSource | FileSource, Field(discriminator="type")]
InputSource = Annotated[
    SocrataSource | PortalSource | FileSource | AirtableSource, Field(discriminator="type")
]


# --- Entries -------------------------------------------------------------------------


class Metadata(_Strict):
    """Catalog metadata for entries whose source has no catalog API (files, derived)."""

    title: str
    notes: str | None = None
    tags: tuple[str, ...] = ()
    license_id: str | None = None


class PortalRef(_Strict):
    """Which CKAN record an entry writes to.

    `id` binds to an existing record and survives renames. `name`, `org`, and `private`
    are used only when the pipeline creates a new record; after that, they belong to
    curators. `org` is the portal organization that publishes the record, and defaults to
    `target.org`.
    """

    id: Uuid | None = None
    name: CkanName | None = None
    org: CkanName | None = None
    private: bool = False


class MirrorEntry(_Strict):
    kind: Literal["mirror"]
    slug: Slug
    source: MirrorSource
    portal: PortalRef = PortalRef()
    merge: MergeOverride = MergeOverride()
    collections: tuple[CkanName, ...] = ()
    metadata: Metadata | None = None

    @model_validator(mode="after")
    def _metadata_matches_source(self) -> MirrorEntry:
        if isinstance(self.source, FileSource) and self.metadata is None:
            raise ValueError("a file mirror needs a `metadata:` block; files have no catalog")
        if isinstance(self.source, SocrataSource) and self.metadata is not None:
            raise ValueError("a Socrata mirror takes its metadata from Socrata; remove `metadata:`")
        return self


class InputEntry(_Strict):
    kind: Literal["input"]
    slug: Slug
    source: InputSource
    # A public page for this input, shown in a derived dataset's `Derived From` extra
    # instead of the source's own URL, which may not open for the public (Airtable).
    link: Annotated[str, Field(pattern=r"^https?://")] | None = None


class RowCountSpec(_Strict):
    min: int | None = None
    max: int | None = None


class RowCountCheck(_Strict):
    row_count: RowCountSpec


class NotNullCheck(_Strict):
    not_null: tuple[str, ...]


class UniqueCheck(_Strict):
    unique: tuple[str, ...]


class RowCountChangeSpec(_Strict):
    max_pct: float


class RowCountChangeCheck(_Strict):
    row_count_change: RowCountChangeSpec


class SqlCheck(_Strict):
    sql: str


# Each check type has exactly one key, and extra keys are forbidden, so a mapping matches
# exactly one of these models.
Check = RowCountCheck | NotNullCheck | UniqueCheck | RowCountChangeCheck | SqlCheck


class DerivedEntry(_Strict):
    kind: Literal["derived"]
    slug: Slug
    inputs: Annotated[tuple[Slug, ...], Field(min_length=1)]
    transform: str
    outputs: Annotated[tuple[Literal["csv", "geojson", "parquet"], ...], Field(min_length=1)]
    columns: Annotated[dict[str, str], Field(min_length=1)]
    checks: tuple[Check, ...] = ()
    metadata: Metadata
    portal: PortalRef = PortalRef()
    merge: MergeOverride = MergeOverride()
    collections: tuple[CkanName, ...] = ()

    def license_to_publish(self) -> str:
        """The license to publish under, required before the record is created or written.

        CAPI chooses a license for every derived dataset and there is no safe default
        (§14.13). An entry may wait for that choice in datasets.yml, so it can be built and
        previewed, but nothing is published until `metadata.license_id` is set.
        """
        if not self.metadata.license_id:
            raise ValueError(
                f"{self.slug} has no `metadata.license_id`, so it can't be published;"
                " CAPI chooses it"
            )
        return self.metadata.license_id

    @property
    def unlicensed(self) -> bool:
        return not self.metadata.license_id


Entry = Annotated[MirrorEntry | InputEntry | DerivedEntry, Field(discriminator="kind")]
WrittenEntry = MirrorEntry | DerivedEntry


# --- The whole file --------------------------------------------------------------------


class Config(_Strict):
    version: Literal[1]
    target: Target
    defaults: Defaults
    datasets: tuple[Entry, ...]

    @model_validator(mode="before")
    @classmethod
    def _default_kind(cls, data: Any) -> Any:
        # `kind` defaults to mirror, but the discriminated union needs it present.
        if not isinstance(data, Mapping):
            return data
        raw = dict(cast(Mapping[str, Any], data))
        datasets = raw.get("datasets")
        if isinstance(datasets, list):
            raw["datasets"] = [
                {"kind": "mirror", **cast(Mapping[str, Any], entry)}
                if isinstance(entry, Mapping)
                else entry
                for entry in cast(list[Any], datasets)
            ]
        return raw

    @model_validator(mode="after")
    def _cross_entry_rules(self) -> Config:
        problems = [
            *self._duplicate_slugs(),
            *self._collections_without_groups(),
            *self._bad_pins(),
            *self._duplicate_sources(),
            *self._duplicate_portal_refs(),
            *self._bad_inputs(),
            *self._cycles(),
        ]
        if problems:
            raise ValueError("; ".join(problems))
        return self

    # Lookups used by the rest of the pipeline.

    def entry(self, slug: str) -> MirrorEntry | InputEntry | DerivedEntry:
        for entry in self.datasets:
            if entry.slug == slug:
                return entry
        raise KeyError(slug)

    def governed_fields(self) -> tuple[str, ...]:
        return self.defaults.merge.fields

    def collections_for(self, entry: WrittenEntry) -> frozenset[str]:
        """Collections the record must belong to: the defaults plus the entry's own.

        Membership is only ever added. Collections a curator adds on the portal are kept,
        and a collection removed from this file is not removed from records already in it.
        """
        return frozenset(self.defaults.collections) | frozenset(entry.collections)

    def pinned_fields(self, entry: WrittenEntry) -> frozenset[str]:
        return frozenset(self.defaults.merge.pin) | frozenset(entry.merge.pin)

    def create_org(self, entry: WrittenEntry) -> str:
        """The organization the pipeline creates this entry's record in."""
        return entry.portal.org or self.target.org

    def create_name(self, entry: WrittenEntry) -> str:
        """The CKAN name used if the pipeline has to create this entry's record."""
        if entry.portal.name:
            return entry.portal.name
        if isinstance(entry, MirrorEntry) and isinstance(entry.source, SocrataSource):
            return f"{self.target.org}--{entry.source.id}"
        return f"{self.target.org}--{entry.slug}"

    # Cross-entry rules. Each returns a list of problems so all are reported at once.

    def _duplicate_slugs(self) -> list[str]:
        seen: set[str] = set()
        dupes: set[str] = set()
        for entry in self.datasets:
            (dupes if entry.slug in seen else seen).add(entry.slug)
        return [f"slug {slug!r} is used more than once" for slug in sorted(dupes)]

    def _collections_without_groups(self) -> list[str]:
        configured = bool(self.defaults.collections) or any(
            not isinstance(e, InputEntry) and e.collections for e in self.datasets
        )
        if configured and "groups" not in self.governed_fields():
            return ["collections are set, so `groups` must be in defaults.merge.fields"]
        return []

    def _bad_pins(self) -> list[str]:
        governed = set(self.governed_fields())
        problems = [
            f"defaults.merge.pin lists {field!r}, which isn't a governed field"
            for field in self.defaults.merge.pin
            if field not in governed
        ]
        for entry in self.datasets:
            if isinstance(entry, InputEntry):
                continue
            problems += [
                f"{entry.slug}: pin lists {field!r}, which isn't a governed field"
                for field in entry.merge.pin
                if field not in governed
            ]
        return problems

    def _duplicate_sources(self) -> list[str]:
        problems: list[str] = []
        seen: dict[tuple[str, ...], str] = {}
        for entry in self.datasets:
            if not isinstance(entry, MirrorEntry):
                continue
            source = entry.source
            key: tuple[str, ...] = (
                (source.type, source.url.rstrip("/"), source.id)
                if isinstance(source, SocrataSource)
                else (source.type, source.url)
            )
            if key in seen:
                problems.append(f"{entry.slug} mirrors the same source as {seen[key]}")
            seen.setdefault(key, entry.slug)
        return problems

    def _duplicate_portal_refs(self) -> list[str]:
        problems: list[str] = []
        ids: dict[str, str] = {}
        names: dict[str, str] = {}
        for entry in self.datasets:
            if isinstance(entry, InputEntry):
                continue
            if entry.portal.id:
                if entry.portal.id in ids:
                    problems.append(f"{entry.slug} and {ids[entry.portal.id]} share portal.id")
                ids.setdefault(entry.portal.id, entry.slug)
            name = self.create_name(entry)
            if name in names:
                problems.append(f"{entry.slug} and {names[name]} would create the same name")
            names.setdefault(name, entry.slug)
        # A record the pipeline writes must not also be declared read-only.
        for entry in self.datasets:
            if (
                isinstance(entry, InputEntry)
                and isinstance(entry.source, PortalSource)
                and entry.source.id in ids
            ):
                problems.append(
                    f"{entry.slug} reads portal record {entry.source.id}, "
                    f"which {ids[entry.source.id]} writes"
                )
        return problems

    def _bad_inputs(self) -> list[str]:
        slugs = {entry.slug for entry in self.datasets}
        problems: list[str] = []
        for entry in self.datasets:
            if not isinstance(entry, DerivedEntry):
                continue
            for name in entry.inputs:
                if name == entry.slug:
                    problems.append(f"{entry.slug} lists itself as an input")
                elif name not in slugs:
                    problems.append(f"{entry.slug} has unknown input {name!r}")
        return problems

    def _cycles(self) -> list[str]:
        graph = {
            entry.slug: entry.inputs for entry in self.datasets if isinstance(entry, DerivedEntry)
        }
        done: set[str] = set()
        problems: list[str] = []

        def visit(slug: str, path: list[str]) -> None:
            if slug in path:
                cycle = [*path[path.index(slug) :], slug]
                problems.append("inputs form a cycle: " + " -> ".join(cycle))
                return
            if slug in done or slug not in graph:
                return
            for child in graph[slug]:
                visit(child, [*path, slug])
            done.add(slug)

        for slug in graph:
            visit(slug, [])
        return problems


def group_name(slug: str) -> str:
    """Dagster asset group for a slug. Group names can't contain hyphens."""
    return slug.replace("-", "_")


DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "datasets.yml"


def load_config(path: Path) -> Config:
    raw: Any = yaml.safe_load(path.read_text())
    return Config.model_validate(raw)


def load_default_config() -> Config:
    """datasets.yml from the repo, or the file named by HARVESTER_CONFIG."""
    return load_config(Path(os.environ.get("HARVESTER_CONFIG", DEFAULT_CONFIG_PATH)))
