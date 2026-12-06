"""What a kept build is compared by beside what dbt compares (ADR 0079): a
change of any of it means a run reads no kept build."""

from pathlib import Path

import pytest

from analytics_transformations.dbt_runs import Where
from analytics_transformations.dbt_settings import UNCOMPARABLE, comparable, settings
from tests.client_repository import kept_env


def _project(tmp_path: Path) -> tuple[dict[str, str], Where]:
    env = kept_env(tmp_path, tmp_path)
    project = tmp_path / "project"
    project.mkdir()
    _ = (project / "dbt_project.yml").write_text("vars: {cutoff: 1}\n")
    return env, Where(project, "local", tmp_path / "target")


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    _ = path.write_text(content)


@pytest.mark.parametrize("name", ["dbt_project.yml", "vars.yml"])
def test_settings_change_with_project_vars(tmp_path: Path, name: str) -> None:
    env, where = _project(tmp_path)
    before = settings(env, where)

    _write(where.project / name, "vars: {cutoff: 2}\n")

    assert settings(env, where) != before


def test_settings_change_with_a_variable_a_model_reads(tmp_path: Path) -> None:
    env, where = _project(tmp_path)
    _write(
        where.project / "models/cutoff.sql",
        "{% if execute %}select {{ env_var('ORDER_CUTOFF') }} as cutoff{% endif %}\n",
    )

    before = settings({**env, "ORDER_CUTOFF": "1"}, where)

    assert before["env_var"] != UNCOMPARABLE
    assert settings({**env, "ORDER_CUTOFF": "2"}, where) != before


@pytest.mark.parametrize("call", ["env_var(name)", "env_var('ORDER_' ~ name)"])
def test_settings_cannot_compare_a_variable_read_by_another_name(
    tmp_path: Path, call: str
) -> None:
    env, where = _project(tmp_path)
    _write(
        where.project / "macros/read.sql",
        f"{{% macro read(name) %}}{{{{ {call} }}}}{{% endmacro %}}\n",
    )

    assert settings(env, where)["env_var"] == UNCOMPARABLE


def test_settings_cannot_compare_a_client_model_that_reads_the_namespace(
    tmp_path: Path,
) -> None:
    env, where = _project(tmp_path)
    toolkit = tmp_path / "toolkit"
    _write(toolkit / "macros/schema.sql", "{{ env_var('DBT_NAMESPACE') }}\n")
    env = {**env, "ANALYTICS_TOOLKIT_DBT": str(toolkit)}
    assert settings(env, where)["env_var"] != UNCOMPARABLE

    _write(where.project / "models/where.sql", "{{ env_var('DBT_NAMESPACE') }}\n")

    assert settings(env, where)["env_var"] == UNCOMPARABLE


def test_settings_change_with_the_profile(tmp_path: Path) -> None:
    env, where = _project(tmp_path)
    profiles = tmp_path / "profiles"
    env = {**env, "DBT_PROFILES_DIR": str(profiles)}
    _write(profiles / "profiles.yml", "local: {target: a}\n")
    before = settings(env, where)

    _write(profiles / "profiles.yml", "local: {target: b}\n")

    assert settings(env, where) != before


def test_settings_change_with_a_variable_the_profile_reads(tmp_path: Path) -> None:
    env, where = _project(tmp_path)
    profiles = tmp_path / "profiles"
    path = "local: {outputs: {dev: {path: \"{{ env_var('WAREHOUSE_PATH') }}\"}}}\n"
    _write(profiles / "profiles.yml", path)
    env = {**env, "DBT_PROFILES_DIR": str(profiles), "WAREHOUSE_PATH": "a.duckdb"}
    before = settings(env, where)

    assert settings({**env, "WAREHOUSE_PATH": "b.duckdb"}, where) != before


def test_settings_cannot_compare_a_profile_that_reads_a_secret(
    tmp_path: Path,
) -> None:
    env, where = _project(tmp_path)
    profiles = tmp_path / "profiles"
    path = "{{ env_var('DBT_ENV_SECRET_PATH') }}"
    _write(
        profiles / "profiles.yml", f"local: {{outputs: {{dev: {{path: '{path}'}}}}}}\n"
    )

    found = settings({**env, "DBT_PROFILES_DIR": str(profiles)}, where)

    assert found["env_var"] == UNCOMPARABLE


def test_settings_change_with_a_dbt_flag_but_not_a_runs_folders(
    tmp_path: Path,
) -> None:
    env, where = _project(tmp_path)
    before = settings(env, where)

    assert settings({**env, "DBT_EMPTY": "true"}, where) != before
    assert settings({**env, "DBT_LOG_PATH": "/elsewhere"}, where) == before
    assert settings({**env, "DBT_NAMESPACE": "dev_draft"}, where) == before


@pytest.mark.parametrize(
    "name",
    ["DBT_WARN_ERROR", "DBT_ENGINE_WARN_ERROR_OPTIONS", "DBT_RESOURCE_TYPES"],
)
def test_settings_are_not_comparable_under_a_flag_no_narrowed_run_may_run_under(
    tmp_path: Path, name: str
) -> None:
    env, where = _project(tmp_path)
    assert comparable(settings(env, where))
    assert comparable(settings({**env, name: "false"}, where))

    assert not comparable(settings({**env, name: "true"}, where))


def test_settings_are_not_comparable_when_project_flags_fail_on_a_warning(
    tmp_path: Path,
) -> None:
    env, where = _project(tmp_path)

    _write(where.project / "dbt_project.yml", "flags: {warn_error: true}\n")

    assert not comparable(settings(env, where))


def test_settings_read_a_models_folder_named_target(tmp_path: Path) -> None:
    env, where = _project(tmp_path)
    _write(
        where.project / "models/target/goal.sql",
        "select {{ env_var('ORDER_GOAL') }} as goal\n",
    )
    _write(where.project / "target/run.sql", "{{ env_var(name) }}\n")

    before = settings({**env, "ORDER_GOAL": "1"}, where)

    assert before["env_var"] != UNCOMPARABLE
    assert settings({**env, "ORDER_GOAL": "2"}, where) != before
