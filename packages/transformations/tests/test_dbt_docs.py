import base64
import json
import os
import re
import subprocess
from pathlib import Path
from typing import cast

import dagster as dg
import pytest
from dulwich import porcelain

from analytics_transformations.dbt_runs import Where
from analytics_transformations.defs import dbt_docs as module
from analytics_transformations.manifest_values import mapping, sequence, text
from tests.client_files import CHECK_CLIENT
from tests.client_repository import AUTHOR, mounted_env, toolkit_repository
from tests.shopify_order_fixtures import GOOD_LINES, GOOD_ORDERS, write_raw

# Docs and lineage cover the whole real dbt project (ADR 0026). dbt reports no
# executed nodes for docs, so the suite cannot check this declaration.
pytestmark = pytest.mark.dbt("fqn:*", "source:*")

DBT = Path(__file__).parents[1] / "dbt"


def _env(tmp_path: Path, **overrides: str) -> dict[str, str]:
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_CLIENT_CONFIG": str(CHECK_CLIENT),
        "DUCKDB_PATH": str(tmp_path / "warehouse.duckdb"),
        "DBT_PROJECT_DIR": str(DBT),
        "COLIBRI_EXECUTABLE": os.environ.get(
            "COLIBRI_EXECUTABLE", str(DBT.parent / "lineage/.venv/bin/colibri")
        ),
        "DBT_PROFILES_DIR": str(DBT),
        **overrides,
    }


def _lineage(page: Path) -> set[tuple[str, str, str, str]]:
    """Column edges in the data a colibri page embeds."""
    encoded = re.search(r'colibriData = JSON\.parse\(atob\("([^"]+)"', page.read_text())
    assert encoded
    data = mapping(cast(object, json.loads(base64.b64decode(encoded[1]))))
    edges = (mapping(edge) for edge in sequence(mapping(data["lineage"])["edges"]))
    # Table-level edges, such as joins, carry empty column names.
    return {
        (
            text(edge["source"]),
            str(edge["sourceColumn"]),
            text(edge["target"]),
            str(edge["targetColumn"]),
        )
        for edge in edges
    }


def test_build_writes_docs_and_column_lineage_pages(tmp_path: Path) -> None:
    site = tmp_path / "docs"
    site.mkdir()
    # Raw tables are loaded, but no model is built yet.
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    # The site documents the client repository's project, as dbt_build
    # builds it, and not the image's copy.
    env = {**_env(tmp_path), **mounted_env(tmp_path, toolkit_repository(tmp_path))}
    pages = module.build_docs(env, site)
    assert pages == (site / "index.html", site / "lineage" / "index.html")
    html = pages[0].read_text()
    # The static page embeds the manifest, so documented models are inside it.
    assert "stg_shopify_orders__orders" in html
    assert sorted(path.name for path in site.iterdir()) == ["index.html", "lineage"]
    assert [path.name for path in (site / "lineage").iterdir()] == ["index.html"]
    for page in pages:
        assert page.stat().st_mode & 0o777 == 0o644
    # Column lineage still traces into the declared, unbuilt models.
    # Both pages are built with usage tracking off.
    assert '"send_anonymous_usage_stats":false' in html.replace(" ", "")
    assert "window.colibriTelemetry = false" in pages[1].read_text()
    traced = _lineage(pages[1])
    assert (
        "source.analytics_toolkit.shopify_orders.orders",
        "source_name",
        "model.analytics_toolkit.stg_shopify_orders__orders",
        "source_name",
    ) in traced


def test_lineage_catalog_declares_relations_the_warehouse_lacks() -> None:
    manifest = {
        "nodes": {
            "model.p.built": {"resource_type": "model"},
            "model.p.staged": {
                "resource_type": "model",
                "database": "db",
                "schema": "s",
                "name": "staged",
                "alias": "staged",
                "columns": {
                    "id": {"name": "id", "data_type": "varchar"},
                    "amount": {"name": "amount", "data_type": "number(12,2)"},
                },
            },
            "test.p.check": {"resource_type": "test"},
        }
    }
    built = {"metadata": {"name": "built"}, "columns": {}}
    catalog = {"metadata": {}, "nodes": {"model.p.built": built}, "sources": {}}
    nodes = mapping(module.lineage_catalog(manifest, catalog)["nodes"])
    assert nodes["model.p.built"] is built
    assert set(nodes) == {"model.p.built", "model.p.staged"}
    assert mapping(nodes["model.p.staged"])["columns"] == {
        "id": {"name": "id", "type": "varchar", "index": 1, "comment": None},
        "amount": {
            "name": "amount",
            "type": "number(12,2)",
            "index": 2,
            "comment": None,
        },
    }


@pytest.mark.parametrize("environment", ["", "staging"], ids=["unset", "unknown"])
def test_build_requires_an_explicit_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, environment: str
) -> None:
    calls: list[Where] = []

    def record(_env: object, where: Where) -> None:
        calls.append(where)

    monkeypatch.setattr(module, "docs_generate", record)
    with pytest.raises(ValueError, match="environment"):
        _ = module.build_docs(
            _env(tmp_path, ANALYTICS_ENVIRONMENT=environment), tmp_path
        )
    assert calls == []


def test_failed_build_keeps_the_previous_site_and_says_why(tmp_path: Path) -> None:
    site = tmp_path / "docs"
    site.mkdir()
    (site / "index.html").write_text("previous")
    repo = toolkit_repository(tmp_path)
    broken = "transform/models/staging/shopify_orders/stg_shopify_orders__broken.sql"
    _ = (repo / broken).write_text(
        "select * from {{ ref('no_such_model') }}\n"
    )
    porcelain.add(str(repo), paths=[str(repo / "transform")])
    _ = porcelain.commit(str(repo), message=b"broken", author=AUTHOR, sign=False)
    env = {**_env(tmp_path), **mounted_env(tmp_path, repo)}

    with pytest.raises(RuntimeError, match="dbt docs generate failed.*no_such_model"):
        _ = module.build_docs(env, site)
    assert [path.name for path in site.iterdir()] == ["index.html"]
    assert (site / "index.html").read_text() == "previous"


def test_failed_lineage_keeps_both_previous_pages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = tmp_path / "docs"
    (site / "lineage").mkdir(parents=True)
    (site / "index.html").write_text("previous docs")
    (site / "lineage" / "index.html").write_text("previous lineage")

    def generate(_env: object, where: Where) -> None:
        # The success test exercises real generation. Here only publication
        # after a later failure matters, so provide a successful first stage.
        _ = (where.target / "manifest.json").write_text('{"nodes": {}}')
        _ = (where.target / "catalog.json").write_text('{"nodes": {}}')
        _ = (where.target / "static_index.html").write_text("new docs")

    def fail_lineage(command: list[str], **_options: object) -> None:
        raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(module, "docs_generate", generate)
    monkeypatch.setattr(module.subprocess, "run", fail_lineage)
    with pytest.raises(RuntimeError, match="colibri generate failed"):
        _ = module.build_docs(_env(tmp_path), site)
    assert (site / "index.html").read_text() == "previous docs"
    assert (site / "lineage" / "index.html").read_text() == "previous lineage"
    assert sorted(path.name for path in site.rglob("*")) == [
        "index.html",
        "index.html",
        "lineage",
    ]


def test_namespace_is_the_environment() -> None:
    assert module.docs_namespace({"ANALYTICS_ENVIRONMENT": "development"}) == (
        "development"
    )
    with pytest.raises(ValueError, match="ANALYTICS_ENVIRONMENT"):
        _ = module.docs_namespace({"ANALYTICS_ENVIRONMENT": "staging"})


def test_sensor_requests_one_build_per_release_image() -> None:
    image = "ghcr.io/example/transformations@sha256:" + "a" * 64
    request = module.release_request({"DAGSTER_CURRENT_IMAGE": image})
    assert isinstance(request, dg.RunRequest)
    assert request.run_key == f"{module.JOB_NAME}:{image}"
    assert isinstance(module.release_request({}), dg.SkipReason)


def test_sensor_starts_stopped() -> None:
    sensor = module.defs.resolve_sensor_def(module.SENSOR_NAME)
    assert sensor.default_status == dg.DefaultSensorStatus.STOPPED


def test_a_failed_release_build_is_retried() -> None:
    # The run key is spent once the release's first run starts, so the run
    # retries itself; generating the site again loads and grants nothing.
    job = module.defs.resolve_job_def(module.JOB_NAME)
    assert job.tags["dagster/max_retries"] == "2"
