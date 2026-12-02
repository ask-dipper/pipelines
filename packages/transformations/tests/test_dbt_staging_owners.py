"""The check uses dbt's deployed project, including its rendered aliases."""

import shutil
from pathlib import Path

from dulwich import porcelain

from analytics_transformations.defs.dbt_staging_owners import inspect_project
from tests.client_repository import AUTHOR, DBT, mounted_env

SAMPLE = DBT.parents[2] / "examples" / "sample-client" / "transform"


def test_the_check_reads_the_committed_client_alias_of_a_disabled_source(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "client"
    _ = porcelain.init(str(repo))
    project = repo / "transform"
    _ = shutil.copytree(SAMPLE, project)
    model = project / "models" / "my_events.sql"
    _ = model.write_text(
        "{{ config(schema='staging', alias='stg_klaviyo__events' "
        "if flags.WHICH == 'build' else 'parse_only_alias') }} select 1 as id"
    )
    _ = (project / "models" / "inlined.sql").write_text(
        "{{ config(materialized='ephemeral', schema='staging', "
        "alias='stg_klaviyo__flows') }} select 1 as id"
    )
    _ = (project / "models" / "archived.sql").write_text(
        "{{ config(enabled=false, schema='staging', alias='stg_klaviyo__profiles') }} "
        "select 1 as id"
    )
    _ = (project / "models" / "elsewhere.sql").write_text(
        "{{ config(schema='marts', alias='stg_klaviyo__events') }} select 1 as id"
    )
    porcelain.add(str(repo), paths=[str(project)])
    revision = porcelain.commit(str(repo), message=b"claim", author=AUTHOR, sign=False)
    env = {**mounted_env(tmp_path, repo), "ANALYTICS_TOOLKIT_DBT": str(DBT)}
    _ = model.write_text(
        "{{ config(schema='marts', alias='different') }} select 1 as id"
    )

    report = inspect_project(env)

    assert report["commit"] == revision.decode()
    assert report["staging_schema"] == "local_staging"
    assert report["models"] == [
        {
            "database": "warehouse",
            "alias": "stg_klaviyo__events",
            "unique_id": "model.sample_client.my_events",
        },
        {
            "database": "warehouse",
            "alias": "stg_klaviyo__profiles",
            "unique_id": "model.sample_client.archived",
        },
    ]
    assert not Path(env["DUCKDB_PATH"]).exists()
