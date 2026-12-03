"""``kit.loaded_schemas`` after a migration and after a drop; the guard on a
load itself is in ``test_windowed``."""

from collections.abc import Callable
from pathlib import Path

import dlt
import pytest
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.loaded_schemas import SplitRawSchemaError, claim, forget
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.writes import open_writes
from analytics_ingestion.source_data import migrate_source
from tests.source_environment import write_environment
from tests.test_kit_coverage import duckdb as duckdb_pipeline
from tests.test_kit_coverage import ducklake, loaded

pytestmark = pytest.mark.usefixtures("release_contract", "staging_owners")


def test_a_migrated_source_cannot_then_load_beside_its_moved_schema(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Two upgrades with no load between them: the second must still find
    # the schema the first one moved the source to.
    env = write_environment(monkeypatch, tmp_path, "")
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    where = target(env, "shopify_orders")
    legacy = where.source_pipeline("shopify_orders_raw")
    _ = open_writes(legacy).run(dlt.resource([{"id": 1}], name="rows"))
    assert migrate_source(env, "shopify_orders")

    with pytest.raises(SplitRawSchemaError, match="raw_shopify_orders"):
        claim(where.source_pipeline("raw_renamed_again"), "shopify_orders")
    claim(where.source_pipeline("raw_shopify_orders"), "shopify_orders")


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_a_dropped_source_is_not_held_to_the_schema_name_it_had(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    # On a shared warehouse something else can take the dropped name later.
    pipeline = loaded(warehouse(tmp_path))
    claim(pipeline, "klaviyo")
    elsewhere = dlt.pipeline(
        "elsewhere",
        pipelines_dir=str(tmp_path / "state"),
        destination=pipeline.destination,
        dataset_name="raw_elsewhere",
    )
    with pytest.raises(SplitRawSchemaError):
        claim(elsewhere, "klaviyo")

    forget(pipeline.destination, "klaviyo")
    forget(pipeline.destination, "never_loaded")

    claim(elsewhere, "klaviyo")
