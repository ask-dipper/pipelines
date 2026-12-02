"""ADR 0029: the local target reads each source's raw DuckDB file read-only.

Loaders write separate raw files under the ingestion state root. With
``DBT_RAW_ROOT`` set on the local target, each enabled source with a
``meta.raw_file`` reads that file through a read-only attachment. Remote
targets (DuckLake, also DuckDB, and Snowflake) and fixture builds without the
setting keep reading the target database.
"""

import json
import os
import subprocess
from pathlib import Path
from typing import cast

import duckdb
import pytest

from tests.client_files import ALL_SOURCES, write_client

# Real dbt project nodes these tests execute or parse (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_roster__clicks",
    "stg_shopify_orders__orders",
    "+stg_shopify_orders__order_tags",
)

ROOT = Path(__file__).parents[1]
ROSTER_FILE = Path("roster/local/roster.duckdb")
SHOPIFY_FILE = Path("shopify_orders/local/shopify_orders.duckdb")


def _dbt(*arguments: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "analytics-dbt",
            *arguments,
            "--project-dir",
            str(ROOT / "dbt"),
            "--profiles-dir",
            str(ROOT / "dbt"),
            "--no-partial-parse",
        ],
        env=dict(os.environ) | env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


def _local(tmp_path: Path, root: Path) -> dict[str, str]:
    return {
        "ANALYTICS_ENVIRONMENT": "ci",
        "DBT_NAMESPACE": "ci_raw_files",
        "DUCKDB_PATH": str(tmp_path / "warehouse.duckdb"),
        "DBT_RAW_ROOT": str(root),
        **write_client(tmp_path / "client", "roster", "shopify_orders"),
    }


def test_local_build_reads_a_separate_raw_file_read_only(tmp_path: Path) -> None:
    root = tmp_path / "ingestion"
    raw = root / ROSTER_FILE
    raw.parent.mkdir(parents=True)
    with duckdb.connect(str(raw)) as db:
        _ = db.execute("create schema raw_roster")
        _ = db.execute(
            "create table raw_roster.clicks as select "
            "'c1' as click_id, '1' as ambassador__contact_id, "
            "'a@example.com' as ambassador__email_address, "
            "'Ada' as ambassador__first_name, 'Lovelace' as ambassador__last_name, "
            "'l1' as referral_link_id, 'https://example.com' as landing_page_url, "
            "null::varchar as referrer_url, 'ua' as user_agent, "
            "null::varchar as query_params, null::varchar as utm_params, "
            "'2026-10-26 12:00:00' as created_at, "
            "'2026-10-26T12:05:00Z'::timestamptz as _synced_at"
        )
    before = raw.read_bytes()

    # The Shopify file is absent, but this selection does not read it.
    result = _dbt(
        "build",
        "--target-path",
        str(tmp_path / "target"),
        "--select",
        "+stg_roster__clicks",
        env=_local(tmp_path, root),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert raw.read_bytes() == before
    assert not (root / SHOPIFY_FILE).exists()
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as db:
        assert db.execute(
            "select table_comment from information_schema.tables "
            "where table_schema = 'ci_raw_files_staging' "
            "and table_name = 'stg_roster__clicks'"
        ).fetchone() == ("model.analytics_toolkit.stg_roster__clicks",)
        # The warehouse holds no copy of raw tables.
        assert db.execute(
            "select count(*) from information_schema.schemata "
            "where schema_name = 'raw_roster'"
        ).fetchone() == (0,)
        # The staging view reads the raw file through its attachment.
        _ = db.execute(f"attach '{raw}' as raw_roster (read_only)")
        assert db.execute(
            "select click_id, ambassador_contact_id, ambassador_email "
            "from ci_raw_files_staging.stg_roster__clicks"
        ).fetchall() == [("c1", 1, "a@example.com")]


def test_missing_raw_file_fails_the_dependent_build_clearly(tmp_path: Path) -> None:
    root = tmp_path / "ingestion"
    root.mkdir()

    result = _dbt(
        "run",
        "--target-path",
        str(tmp_path / "target"),
        "--select",
        "stg_shopify_orders__orders",
        env=_local(tmp_path, root),
    )

    assert result.returncode != 0
    assert (
        f"Raw file for source shopify_orders is missing: {root / SHOPIFY_FILE}"
        in result.stdout
    ), result.stdout
    assert list(root.iterdir()) == []


def test_loader_shaped_shopify_file_reads_its_lowercase_schema(
    tmp_path: Path,
) -> None:
    """The loader lowercases its default schema on DuckDB."""
    root = tmp_path / "ingestion"
    raw = root / SHOPIFY_FILE
    raw.parent.mkdir(parents=True)
    with duckdb.connect(str(raw)) as db:
        _ = db.execute("create schema raw_shopify_orders")
        _ = db.execute(
            "create table raw_shopify_orders.orders__tags as select "
            "'s1' as shop_id, 'o1' as order_id, ' Gift ' as tag"
        )

    result = _dbt(
        "run",
        "--target-path",
        str(tmp_path / "target"),
        "--select",
        "stg_shopify_orders__order_tags",
        env=_local(tmp_path, root),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as db:
        _ = db.execute(f"attach '{raw}' as raw_shopify_orders (read_only)")
        tags = "ci_raw_files_staging.stg_shopify_orders__order_tags"
        assert db.execute(f"select normalized_tag from {tags}").fetchall() == [
            ("gift",)
        ]


def _source_relations(target: Path, env: dict[str, str]) -> dict[str, str]:
    result = _dbt("parse", "--target-path", str(target), env=env)
    assert result.returncode == 0, result.stdout + result.stderr
    manifest = cast(
        dict[str, dict[str, dict[str, str]]],
        json.loads((target / "manifest.json").read_text()),
    )
    return {key: node["relation_name"] for key, node in manifest["sources"].items()}


# client_dbt's unit tests cover both remote environments mapping to each
# warehouse target. Here test each target's real source rendering once.
@pytest.mark.parametrize(
    ("warehouse", "database"),
    [("snowflake", "FIXTURE_RAW."), ("ducklake", '"lake".')],
)
def test_remote_targets_ignore_local_raw_files(
    tmp_path: Path, warehouse: str, database: str
) -> None:
    # Parsing opens no warehouse connection, so fixture credentials suffice.
    client = tmp_path / "client.yaml"
    _ = client.write_text(
        ALL_SOURCES.read_text().replace(
            "warehouse: ducklake", f"warehouse: {warehouse}"
        )
    )
    password = tmp_path / "catalog_password"
    _ = password.write_text("fixture")
    env = {
        "ANALYTICS_ENVIRONMENT": "development",
        "DBT_NAMESPACE": "candidate",
        "SNOWFLAKE_ACCOUNT": "fixture",
        "SNOWFLAKE_USER": "fixture",
        "SNOWFLAKE_DATABASE": "FIXTURE_RAW",
        "DUCKLAKE_CATALOG_PASSWORD_PATH": str(password),
        "ANALYTICS_CLIENT_CONFIG": str(client),
    }
    plain = _source_relations(tmp_path / "plain", env)
    attached = _source_relations(
        tmp_path / "attached", env | {"DBT_RAW_ROOT": str(tmp_path)}
    )

    assert attached == plain
    assert all(name.startswith(database) for name in plain.values()), plain


def test_local_target_names_attached_files_only_when_configured(
    tmp_path: Path,
) -> None:
    env = _local(tmp_path, tmp_path)
    attached = _source_relations(tmp_path / "attached", env)
    plain = _source_relations(
        tmp_path / "plain", {k: v for k, v in env.items() if k != "DBT_RAW_ROOT"}
    )

    def database(relations: dict[str, str], source: str) -> set[str]:
        return {
            name.split(".")[0]
            for key, name in relations.items()
            if key.split(".")[2] == source
        }

    assert set(plain) == set(attached)
    assert {name.split(".")[0] for name in plain.values()} == {'"warehouse"'}
    assert database(attached, "shopify_orders") == {'"raw_shopify_orders"'}
    assert database(attached, "roster") == {'"raw_roster"'}


def test_every_source_reads_its_loader_file_and_lowercase_schema(
    tmp_path: Path,
) -> None:
    """Each loader writes <source>/local/<source>.duckdb under the ingestion
    state root and lowercases its dataset name on DuckDB."""
    target = tmp_path / "target"
    env = _local(tmp_path, tmp_path) | {
        "ANALYTICS_CLIENT_CONFIG": str(ALL_SOURCES),
    }
    result = _dbt("parse", "--target-path", str(target), env=env)
    assert result.returncode == 0, result.stdout + result.stderr
    manifest = cast(
        dict[str, dict[str, dict[str, object]]],
        json.loads((target / "manifest.json").read_text()),
    )
    sources = {
        (
            # The folder is the client.yaml source that loads the file.
            Path(cast(str, node["original_file_path"])).parent.name,
            cast(str, node["database"]),
            cast(str, node["schema"]),
            # A source with named connections reads each one's file.
            cast(dict[str, str], node["meta"]).get("raw_file", "<each connection>"),
        )
        for node in manifest["sources"].values()
    }
    folders = {path.name for path in (ROOT / "dbt/models/staging").iterdir()}

    # Each VeraCore connection loads raw_veracore_<name>; the source carries
    # no parse-time database/schema Jinja because union_connections() and
    # attach_raw_files() resolve each enabled connection at runtime (#213).
    assert sources == {
        ("veracore", "warehouse", "veracore", "<each connection>"),
        *(
            (name, f"raw_{name}", f"raw_{name}", f"{name}/local/{name}.duckdb")
            for name in folders - {"veracore"}
        ),
    }
