"""Smoke check of the running local or CI stack, from inside the webserver.

Waits for both code locations to load, launches `scaffold_check` in each and
`dbt_docs` in transformations, then checks that the password-protected docs
site serves the pages that job wrote. Uses only the standard library.
"""

import base64
import http.client
import json
import os
import time
from collections.abc import Mapping

TIMEOUT = 15
LOAD_TIMEOUT = 60
RUN_TIMEOUT = 150
FINISHED = ("SUCCESS", "FAILURE", "CANCELED")
WORKSPACE = """{ workspaceOrError { __typename
    ... on Workspace { locationEntries { name loadStatus
      locationOrLoadError { __typename ... on PythonError { message } } } }
    ... on PythonError { message } } }"""
REPOSITORIES = """{ repositoriesOrError { __typename
    ... on RepositoryConnection { nodes { name location { name } } }
    ... on PythonError { message } } }"""
LAUNCH = """mutation Launch($params: ExecutionParams!) {
    launchRun(executionParams: $params) { __typename
      ... on LaunchRunSuccess { run { runId } }
      ... on PythonError { message } } }"""
RUN = """query Run($id: ID!) {
    runOrError(runId: $id) { __typename ... on Run { status } } }"""


class SmokeError(Exception):
    pass


def as_object(value: object, context: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise SmokeError(f"{context}: expected an object, got {value!r}")
    return {str(key): item for key, item in value.items()}  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType] # JSON keys are strings.


def as_list(value: object, context: str) -> list[object]:
    if not isinstance(value, list):
        raise SmokeError(f"{context}: expected a list, got {value!r}")
    return list(value)  # pyright: ignore[reportUnknownArgumentType] # Callers parse each item.


def as_string(value: object, context: str) -> str:
    if not isinstance(value, str):
        raise SmokeError(f"{context}: expected a string, got {value!r}")
    return value


def graphql(
    query: str, variables: Mapping[str, object] | None = None
) -> dict[str, object]:
    connection = http.client.HTTPConnection("localhost", 3000, timeout=TIMEOUT)
    try:
        body = json.dumps({"query": query, "variables": variables or {}})
        connection.request(
            "POST", "/graphql", body, {"Content-Type": "application/json"}
        )
        response = connection.getresponse()
        if response.status != 200:
            raise SmokeError(f"Dagster GraphQL returned {response.status}")
        parsed: object = json.loads(response.read())  # pyright: ignore[reportAny] # Parsed below.
        result = as_object(parsed, "Dagster GraphQL response")
    finally:
        connection.close()
    if "errors" in result:
        raise SmokeError(f"Dagster GraphQL errors: {json.dumps(result['errors'])}")
    return as_object(result.get("data"), "Dagster GraphQL data")


def wait_for_code_locations() -> None:
    """The webserver reports healthy before its workspace finishes loading."""
    deadline = time.monotonic() + LOAD_TIMEOUT
    while True:
        data = graphql(WORKSPACE)
        workspace = as_object(data.get("workspaceOrError"), "workspace")
        if workspace.get("__typename") != "Workspace":
            raise SmokeError(f"Dagster workspace: {json.dumps(workspace)}")
        entries = [
            as_object(entry, "location entry")
            for entry in as_list(workspace.get("locationEntries"), "location entries")
        ]
        if not entries:
            raise SmokeError("Dagster has no code locations")
        loading = [
            str(e.get("name")) for e in entries if e.get("loadStatus") != "LOADED"
        ]
        if not loading:
            for entry in entries:
                location = entry.get("locationOrLoadError")
                loaded = location is not None and (
                    as_object(location, "location").get("__typename")
                    == "RepositoryLocation"
                )
                if not loaded:
                    name = entry.get("name")
                    error = json.dumps(location)
                    raise SmokeError(f"Code location {name} did not load: {error}")
            return
        if time.monotonic() >= deadline:
            raise SmokeError(f"Code locations still loading: {', '.join(loading)}")
        time.sleep(2)


def repositories() -> dict[str, str]:
    """Map each code location to its repository name."""
    data = graphql(REPOSITORIES)
    connection = as_object(data.get("repositoriesOrError"), "repositories")
    if connection.get("__typename") != "RepositoryConnection":
        raise SmokeError(f"Dagster repositories: {json.dumps(connection)}")
    found: dict[str, str] = {}
    for node in as_list(connection.get("nodes"), "repositories"):
        repository = as_object(node, "repository")
        location = as_object(repository.get("location"), "repository location")
        found[as_string(location.get("name"), "location name")] = as_string(
            repository.get("name"), "repository name"
        )
    if sorted(found) != ["ingestion", "transformations"]:
        raise SmokeError(
            f"Expected ingestion and transformations, found {sorted(found)}"
        )
    return found


def run_job(location: str, repository: str, job: str) -> str:
    """Launch a job and wait for it to succeed."""
    launch = graphql(
        LAUNCH,
        {
            "params": {
                "selector": {
                    "repositoryLocationName": location,
                    "repositoryName": repository,
                    "jobName": job,
                },
                "runConfigData": {},
            }
        },
    )
    launched = as_object(launch.get("launchRun"), "launchRun")
    if launched.get("__typename") != "LaunchRunSuccess":
        raise SmokeError(f"{location} {job} did not launch: {json.dumps(launched)}")
    run_id = as_string(as_object(launched.get("run"), "run").get("runId"), "runId")
    deadline = time.monotonic() + RUN_TIMEOUT
    status = "NOT_STARTED"
    while time.monotonic() < deadline:
        result = graphql(RUN, {"id": run_id})
        run = as_object(result.get("runOrError"), "runOrError")
        if run.get("__typename") != "Run":
            raise SmokeError(f"{location} {job} run {run_id}: {json.dumps(run)}")
        status = as_string(run.get("status"), "run status")
        if status in FINISHED:
            break
        time.sleep(2)
    if status != "SUCCESS":
        raise SmokeError(f"{location} {job} run {run_id}: {status}")
    return run_id


def get_docs(path: str, credentials: str | None) -> tuple[int, dict[str, str], str]:
    """Return the status, lowercase headers and body of a docs page."""
    headers: dict[str, str] = {}
    if credentials is not None:
        token = base64.b64encode(credentials.encode()).decode()
        headers["Authorization"] = f"Basic {token}"
    connection = http.client.HTTPConnection("docs", 8080, timeout=TIMEOUT)
    try:
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        received = {key.lower(): value for key, value in response.getheaders()}
        return response.status, received, response.read().decode()
    finally:
        connection.close()


def check_docs_site(password: str) -> None:
    """The docs service requires the password and serves the pages the job wrote."""
    for path, expected in (
        ("/", "stg_shopify_orders__orders"),
        ("/lineage/", "colibriTelemetry = false"),
    ):
        for credentials in (None, "analytics:wrong-password"):
            status, _, _ = get_docs(path, credentials)
            if status != 401:
                raise SmokeError(
                    f"Docs {path} with {credentials!r} returned {status}, not 401"
                )
        status, headers, body = get_docs(path, f"analytics:{password}")
        if status != 200:
            raise SmokeError(f"Docs {path} returned {status}")
        if "server" in headers:
            raise SmokeError(f"Docs {path} reveals its server: {headers['server']}")
        # The lineage page carries third-party analytics code; the policy blocks
        # every connection it could make even if its opt-out were ignored.
        if "connect-src 'none'" not in headers.get("content-security-policy", ""):
            raise SmokeError(
                f"Docs {path} lacks connect-src 'none' in its security policy"
            )
        if expected not in body:
            raise SmokeError(f"Docs {path} does not contain {expected!r}")


def main() -> None:
    password = os.environ.get("DOCS_SMOKE_PASSWORD")
    if not password:
        raise SmokeError("Set DOCS_SMOKE_PASSWORD to the fixture password")
    wait_for_code_locations()
    found = repositories()
    for location, repository in found.items():
        run_id = run_job(location, repository, "scaffold_check")
        print(f"{location}: isolated scaffold_check run {run_id} succeeded")
    docs_run = run_job("transformations", found["transformations"], "dbt_docs")
    check_docs_site(password)
    print(f"transformations: dbt_docs run {docs_run} built the docs and lineage pages")


if __name__ == "__main__":
    main()
