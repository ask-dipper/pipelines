"""Ask the transformations location for a fresh, read-only dbt ownership check."""

import hashlib
import os
import time
from collections.abc import Mapping

import dagster as dg
import requests
from analytics_client_config import config_path
from dulwich.errors import NotGitRepository
from dulwich.repo import Repo
from pydantic import AliasPath, BaseModel, Field

from analytics_ingestion.kit.drop import DropFailed, staging_names
from analytics_ingestion.kit.runtime import DuckLake, MotherDuck, Snowflake, target
from analytics_ingestion.source_data import Owned, local_warehouse

LOCATION = """{workspaceLocationEntryOrError(name:"transformations") {
  ... on WorkspaceLocationEntry {versionKey locationOrLoadError { __typename }} }}"""
LAUNCH = """mutation {launchRun(executionParams:{selector:{
  repositoryLocationName:"transformations",repositoryName:"__repository__",
  jobName:"dbt_staging_owners"}}) { ... on LaunchRunSuccess {run {runId}} }}"""
WAIT_SECONDS = 600


class Location(BaseModel):
    version: str = Field(
        validation_alias=AliasPath(
            "data", "workspaceLocationEntryOrError", "versionKey"
        )
    )
    kind: str = Field(
        validation_alias=AliasPath(
            "data", "workspaceLocationEntryOrError", "locationOrLoadError", "__typename"
        )
    )


class Launch(BaseModel):
    run_id: str = Field(validation_alias=AliasPath("data", "launchRun", "run", "runId"))


class Claim(BaseModel):
    database: str
    alias: str
    unique_id: str


class Ownership(BaseModel):
    commit: str | None
    settings: str
    staging_schema: str
    catalog: str
    models: list[Claim]


def _query(query: str) -> bytes:
    url = os.environ.get("ANALYTICS_DAGSTER_URL", "http://webserver:3000").rstrip("/")
    try:
        response = requests.post(f"{url}/graphql", json={"query": query}, timeout=15)
        response.raise_for_status()
        return response.content
    except requests.RequestException:
        raise DropFailed(
            "Cannot reach Dagster for the staging ownership check; retry."
        ) from None


def _version() -> str:
    location = Location.model_validate_json(_query(LOCATION))
    if location.kind != "RepositoryLocation":
        raise DropFailed("The transformations code location is not loaded; retry.")
    return location.version


def _wait(instance: dg.DagsterInstance, run_id: str) -> Ownership:
    deadline = time.monotonic() + WAIT_SECONDS
    while time.monotonic() < deadline:
        run = instance.get_run_by_id(run_id)
        if run and run.is_finished:
            if run.status != dg.DagsterRunStatus.SUCCESS:
                raise DropFailed(
                    f"Staging ownership check {run_id} failed; nothing was deleted."
                )
            for entry in instance.all_logs(run_id, dg.DagsterEventType.STEP_OUTPUT):
                event = entry.dagster_event
                if event and event.step_key == "inspect_staging":
                    report = event.step_output_data.metadata.get("ownership")
                    if isinstance(report, dg.JsonMetadataValue):
                        return Ownership.model_validate(report.value)
            raise DropFailed("The dbt check returned no staging ownership report.")
        time.sleep(1)
    raise DropFailed(
        f"Timed out waiting for the staging ownership check (run {run_id}); retry."
    )


def fresh_ownership(instance: dg.DagsterInstance) -> Ownership:
    """Use only this request's run, in the deployment in which it started."""
    try:
        version = _version()
        launch = Launch.model_validate_json(_query(LAUNCH))
        report = _wait(instance, launch.run_id)
        if version != _version():
            raise DropFailed(
                "The transformations deployment changed during the check; retry."
            )
        return report
    except ValueError:
        raise DropFailed(
            "Dagster could not verify the current dbt project; nothing was deleted."
        ) from None


def _revision(env: Mapping[str, str]) -> str | None:
    repository = env.get("ANALYTICS_CLIENT_REPO")
    if not repository:
        return None
    try:
        with Repo(repository) as repo:
            return repo.head().decode()
    except (NotGitRepository, KeyError):
        raise DropFailed(
            "Cannot verify the current client commit; nothing was deleted."
        ) from None


def _database(env: Mapping[str, str], what: Owned) -> str:
    match target(env, what.target).warehouse:
        case Snowflake(database=name) | MotherDuck(database=name):
            return name
        case DuckLake():
            return "lake"
        case None:
            return local_warehouse(env).stem


def project_state(env: Mapping[str, str]) -> tuple[str | None, str]:
    return _revision(env), hashlib.sha256(config_path(env).read_bytes()).hexdigest()


def check_project(
    instance: dg.DagsterInstance, env: Mapping[str, str], what: Owned
) -> tuple[str | None, str] | None:
    if what.staging is None or not (names := staging_names(what.staging)):
        return None
    before = project_state(env)
    report = fresh_ownership(instance)
    if (report.commit, report.settings) != before:
        raise DropFailed(
            "The client project or settings differ from the staging check; retry."
        )
    if report.staging_schema != f"{env['ANALYTICS_ENVIRONMENT']}_staging":
        raise DropFailed(
            "The dbt check used a different environment; nothing was deleted."
        )
    database = _database(env, what).lower()
    if report.catalog.lower() != database:
        raise DropFailed(
            "The dbt check names a different warehouse; nothing was deleted."
        )
    for claim in report.models:
        if claim.database.lower() == database and claim.alias.lower() in names:
            raise DropFailed(
                f"Client model {claim.unique_id} claims "
                f"{report.staging_schema}.{claim.alias}; nothing was deleted."
            )
    return before
