"""Turn a CKAN-shaped package into a comparable `Record` (design §6.5).

CKAN doesn't return exactly what it was sent: tags come back as objects, absent values as
`""` or `null`, strings may gain or lose surrounding whitespace. Every comparison in the
merge runs on `Record`s, never on raw packages, so these differences can't make an
untouched field look edited.

`normalize(normalize(x))` must equal `normalize(x)`: snapshots store normalized records,
and base is compared with no further processing.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any, cast

# Scalar fields normalize to a string or None; name-list fields to a sorted tuple of names.
Value = str | tuple[str, ...] | None

NAME_LIST_FIELDS = frozenset({"tags", "groups"})

ResourceKey = Callable[[str], str]


@dataclass(frozen=True)
class Resource:
    url: str
    fields: Mapping[str, str | None]


@dataclass(frozen=True)
class Record:
    """The parts of a package the merge compares: governed fields, resources, extras."""

    fields: Mapping[str, Value]
    resources: Mapping[str, Resource]  # by resource key
    extras: Mapping[str, str]

    def to_json(self) -> dict[str, Any]:
        return {
            "fields": {k: list(v) if isinstance(v, tuple) else v for k, v in self.fields.items()},
            "resources": {
                key: {"url": r.url, "fields": dict(r.fields)} for key, r in self.resources.items()
            },
            "extras": dict(self.extras),
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> Record:
        fields: dict[str, Value] = {
            k: tuple(cast(list[str], v)) if isinstance(v, list) else cast(Value, v)
            for k, v in cast(Mapping[str, Any], data["fields"]).items()
        }
        resources = {
            key: Resource(url=r["url"], fields=dict(r["fields"]))
            for key, r in cast(Mapping[str, Any], data["resources"]).items()
        }
        return cls(fields=fields, resources=resources, extras=dict(data["extras"]))


def scalar(raw: Any) -> str | None:
    if raw is None or (isinstance(raw, list | tuple | dict) and not raw):
        return None
    text = str(cast(object, raw)).strip()  # str.strip() also removes non-breaking spaces
    return text or None


def names(raw: Any) -> tuple[str, ...] | None:
    """`[{"name": "a", ...}, "b"]` -> `("a", "b")`; empty -> None."""
    if not raw:
        return None
    found: set[str] = set()
    for item in cast(Iterable[Any], raw):
        name = scalar(
            cast(Mapping[str, Any], item).get("name") if isinstance(item, Mapping) else item
        )
        if name:
            found.add(name)
    return tuple(sorted(found)) or None


def value(field: str, raw: Any) -> Value:
    return names(raw) if field in NAME_LIST_FIELDS else scalar(raw)


def full_url_key(url: str) -> str:
    """Default resource key: the whole URL. Sources can supply a looser one (§6.4)."""
    return url


def normalize(
    package: Mapping[str, Any],
    *,
    fields: Iterable[str],
    resource_fields: Iterable[str],
    resource_key: ResourceKey = full_url_key,
    volatile_extras: frozenset[str] = frozenset(),
) -> Record:
    resource_fields = tuple(resource_fields)
    resources: dict[str, Resource] = {}
    for raw in cast(Iterable[Mapping[str, Any]], package.get("resources") or ()):
        url = scalar(raw.get("url")) or ""
        key = resource_key(url)
        # Two resources with the same key would collide; keep both, distinguished by order.
        unique, n = key, 2
        while unique in resources:
            unique, n = f"{key}#{n}", n + 1
        resources[unique] = Resource(
            url=url, fields={f: scalar(raw.get(f)) for f in resource_fields}
        )

    extras: dict[str, str] = {}
    for item in cast(Iterable[Mapping[str, Any]], package.get("extras") or ()):
        key = scalar(item.get("key"))
        text = scalar(item.get("value"))
        if key and text and key not in volatile_extras:
            extras[key] = text

    return Record(
        fields={f: value(f, package.get(f)) for f in fields},
        resources=resources,
        extras=extras,
    )


def to_package(record: Record) -> dict[str, Any]:
    """A plain CKAN-shaped dict for a record. Doesn't carry CKAN ids; not for writing."""
    package: dict[str, Any] = {}
    for field, v in record.fields.items():
        if isinstance(v, tuple):
            package[field] = [{"name": n} for n in v]
        else:
            package[field] = v
    package["resources"] = [{"url": r.url, **r.fields} for r in record.resources.values()]
    package["extras"] = [{"key": k, "value": v} for k, v in record.extras.items()]
    return package
