"""Steps of the upgrade rehearsal (scripts/platform.d/upgrade.sh), run inside
a stack's ingestion container. Uses only the standard library, so the
previous release's image runs them too.

    python - run JOB [DAY]    start a job, for a day if it loads by day, and wait
    python - settle           wait until no run is in progress; none failed
    python - upgraded         wait until raw_upgrade has nothing left to do, in
                              the candidate's image only
    python - names FILE       on the host: the previous release's
                              raw_schema_names.json on standard input, the
                              candidate's in FILE
"""

import http.client
import json
import subprocess
import sys
import time
from typing import cast

RUN_TIMEOUT = 300
SETTLE_TIMEOUT = 600
# Longer than a sensor's interval, so a run a sensor is about to start counts.
QUIET_SECONDS = 45
UPGRADE_TIMEOUT = 300
# analytics_ingestion.upgrade_preview's exit status when an upgrade would stop.
BLOCKED = 2
IN_PROGRESS = ("QUEUED", "NOT_STARTED", "STARTING", "STARTED", "CANCELING", "MANAGED")
JOBS = """{ repositoriesOrError { ... on RepositoryConnection {
    nodes { name location { name } pipelines { name } } } } }"""
LAUNCH = """mutation Launch($params: ExecutionParams!) {
    launchRun(executionParams: $params) { __typename
      ... on LaunchRunSuccess { run { runId } }
      ... on PythonError { message } } }"""
RUN = "query Run($id: ID!) { runOrError(runId: $id) { ... on Run { status } } }"
RUNS = "{ runsOrError { ... on Runs { results { runId jobName status } } } }"

Json = dict[str, "Json"] | list["Json"] | str | int | float | bool | None


class RehearsalError(Exception):
    pass


def at(value: Json, *path: str) -> Json:
    """The value under ``path`` in nested JSON objects."""
    for key in path:
        if not isinstance(value, dict) or key not in value:
            raise RehearsalError(f"No {key} in {json.dumps(value)}")
        value = value[key]
    return value


def items(value: Json) -> list[Json]:
    if not isinstance(value, list):
        raise RehearsalError(f"Expected a list, found {json.dumps(value)}")
    return value


def graphql(query: str, variables: Json = None) -> Json:
    connection = http.client.HTTPConnection("webserver", 3000, timeout=30)
    try:
        body = json.dumps({"query": query, "variables": variables or {}})
        connection.request(
            "POST", "/graphql", body, {"Content-Type": "application/json"}
        )
        response = connection.getresponse()
        if response.status != 200:
            raise RehearsalError(f"Dagster GraphQL returned {response.status}")
        result = cast(Json, json.loads(response.read()))
    finally:
        connection.close()
    if isinstance(result, dict) and "errors" in result:
        raise RehearsalError(f"Dagster GraphQL errors: {json.dumps(result['errors'])}")
    return at(result, "data")


def run(job: str, day: str | None) -> None:
    """Start one of the release's own jobs and wait for it to succeed."""
    for repository in items(at(graphql(JOBS), "repositoriesOrError", "nodes")):
        if any(
            at(found, "name") == job for found in items(at(repository, "pipelines"))
        ):
            break
    else:
        raise RehearsalError(f"No {job} job in this stack")
    tags: list[Json] = (
        [] if day is None else [{"key": "dagster/partition", "value": day}]
    )
    launched = at(
        graphql(
            LAUNCH,
            {
                "params": {
                    "selector": {
                        "repositoryLocationName": at(repository, "location", "name"),
                        "repositoryName": at(repository, "name"),
                        "jobName": job,
                    },
                    "runConfigData": {},
                    "executionMetadata": {"tags": tags},
                }
            },
        ),
        "launchRun",
    )
    if at(launched, "__typename") != "LaunchRunSuccess":
        raise RehearsalError(f"{job} did not start: {json.dumps(launched)}")
    run_id = at(launched, "run", "runId")
    deadline = time.monotonic() + RUN_TIMEOUT
    status: Json = "NOT_STARTED"
    while time.monotonic() < deadline and status in IN_PROGRESS:
        time.sleep(2)
        status = at(graphql(RUN, {"id": run_id}), "runOrError", "status")
    if status != "SUCCESS":
        raise RehearsalError(f"{job} run {run_id}: {status}")


def settle() -> None:
    """Wait for the runs that sensors start, such as the build after a load
    and raw_upgrade after a release. Every run must have succeeded."""
    deadline = time.monotonic() + SETTLE_TIMEOUT
    quiet_since = time.monotonic()
    runs: list[Json] = []
    while time.monotonic() - quiet_since < QUIET_SECONDS:
        if time.monotonic() >= deadline:
            raise RehearsalError(f"Runs still in progress: {json.dumps(runs)}")
        time.sleep(5)
        runs = items(at(graphql(RUNS), "runsOrError", "results"))
        if any(at(run, "status") in IN_PROGRESS for run in runs):
            quiet_since = time.monotonic()
    failed = [run for run in runs if at(run, "status") != "SUCCESS"]
    if failed:
        raise RehearsalError(f"Runs did not succeed: {json.dumps(failed)}")
    jobs = sorted({str(at(run, "jobName")) for run in runs})
    print(f"{len(runs)} runs succeeded: {', '.join(jobs)}")


def upgraded() -> None:
    """Loads and builds refuse until raw_upgrade has run, so wait until the
    candidate's preview of it (ADR 0075) finds nothing left to do."""
    deadline = time.monotonic() + UPGRADE_TIMEOUT
    while True:
        preview = subprocess.run(
            [sys.executable, "-m", "analytics_ingestion.upgrade_preview"],
            capture_output=True,
            text=True,
            check=False,
        )
        if preview.returncode == BLOCKED:
            raise RehearsalError(f"raw_upgrade would stop: {preview.stdout}")
        # A preview can fail while a migration moves the tables it reads.
        left: Json = f"exit {preview.returncode}: {preview.stderr}"
        if preview.returncode == 0:
            plans = cast(Json, json.loads(preview.stdout))
            if not isinstance(plans, dict):
                raise RehearsalError(f"Not a preview: {preview.stdout}")
            left = {
                source: plan
                for source, plan in plans.items()
                if at(plan, "add")
                or any(at(m, "action") != "none" for m in items(at(plan, "migrations")))
            }
        if not left:
            return
        if time.monotonic() >= deadline:
            raise RehearsalError(f"raw_upgrade left work undone: {json.dumps(left)}")
        time.sleep(5)


def names(candidate: str) -> None:
    """Every raw schema the previous release recorded for a source must still
    be recorded for it, so the package test (test_raw_schema.py) holds the
    candidate to a migration for each. An edit of the record can't drop one."""
    previous = sys.stdin.read()
    if not previous.strip():
        return  # The previous release predates the record.
    was = cast(Json, json.loads(previous))
    with open(candidate, encoding="utf-8") as file:
        now = cast(Json, json.load(file))
    if not isinstance(was, dict) or not isinstance(now, dict):
        raise RehearsalError("raw_schema_names.json is not an object")
    dropped = {
        source: sorted(gone)
        for source, recorded in was.items()
        if (
            gone := {str(n) for n in items(recorded)}
            - {str(n) for n in items(now.get(source, []))}
        )
    }
    if dropped:
        raise RehearsalError(
            f"{candidate} no longer lists raw schemas the previous release "
            f"wrote: {json.dumps(dropped)}. Keep each after the source's current "
            "name; the test then requires a migration for it"
        )


def main(arguments: list[str]) -> int:
    try:
        match arguments:
            case ["run", job]:
                run(job, None)
            case ["run", job, day]:
                run(job, day)
            case ["settle"]:
                settle()
            case ["upgraded"]:
                upgraded()
            case ["names", candidate]:
                names(candidate)
            case _:
                print(__doc__, file=sys.stderr)
                return 2
    except RehearsalError as error:
        print(f"Upgrade rehearsal: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
