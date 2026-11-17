"""Small builders for merge tests."""

from __future__ import annotations

from collections.abc import Mapping

from harvester.merge.normalize import Record, Resource, Value


def res(url: str, name: str | None = None, description: str | None = None) -> Resource:
    return Resource(url=url, fields={"name": name, "description": description, "format": None})


def rec(
    fields: Mapping[str, Value] | None = None,
    resources: Mapping[str, Resource] | None = None,
    extras: Mapping[str, str] | None = None,
) -> Record:
    return Record(
        fields=dict(fields or {}), resources=dict(resources or {}), extras=dict(extras or {})
    )
