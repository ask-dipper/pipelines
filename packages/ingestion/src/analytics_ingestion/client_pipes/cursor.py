"""Protect the last cursor when dlt switches from orjson to simplejson.

dlt recognizes repeated rows at the boundary by the hash of their serialized
key, or the entire row without a key. Floats can have different spellings.
An older append could therefore write a row twice. Check once per resource,
inside extraction so dlt has already restored any state from the warehouse.
"""

from typing import cast

import dlt
from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.client_pipes.pipe import PipeError

MARKER = "simplejson_cursor"


def _has_hashes(state: object) -> bool:
    if not isinstance(state, dict):
        return False
    return any(
        isinstance(cursor, dict)
        and bool(cast(dict[str, object], cursor).get("unique_hashes"))
        for cursor in cast(dict[str, object], state).values()
    )


def _safe(pipeline: Pipeline, resource: DltResource) -> bool:
    if resource.write_disposition == "replace":
        return True
    table = resource.compute_table_schema()
    keys = {
        name
        for name, spec in table.get("columns", {}).items()
        if spec.get("primary_key")
    }
    if not keys:
        return False
    if resource.write_disposition == "merge":
        return True
    if not pipeline.default_schema_name:
        return False
    previous = pipeline.default_schema.tables.get(table.get("name") or resource.name)
    if not previous:
        return False
    before = {
        name: spec.get("data_type")
        for name, spec in previous.get("columns", {}).items()
        if spec.get("primary_key")
    }
    return keys == before.keys() and set(before.values()) <= {"text", "bigint", "bool"}


def protect_cursor(pipeline: Pipeline, resource: DltResource) -> None:
    """Record a successful transition alongside the resource's own cursor."""
    if resource.incremental is None:
        return
    checked = False

    def check(item: object) -> object:
        nonlocal checked
        if checked:
            return item
        state: dict[str, object] = dlt.current.resource_state()
        if (
            not state.get(MARKER)
            and _has_hashes(state.get("incremental"))
            and not _safe(pipeline, resource)
        ):
            raise PipeError(
                "This older cursor may replay rows. Set a stable primary key "
                "and write_disposition: merge before loading it again."
            )
        state[MARKER] = True
        checked = True
        return item

    _ = resource.add_map(check, insert_at=1)
