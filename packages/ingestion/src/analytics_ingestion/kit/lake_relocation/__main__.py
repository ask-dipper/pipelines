"""Host cutover subcommands. Durable state stays with the selected client's catalog
cluster."""

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Sequence
from typing import cast
from uuid import UUID

import dagster as dg

from analytics_ingestion.kit.lake_relocation.operations import (
    finish,
    plan_pause,
    prepare,
    switch,
)
from analytics_ingestion.kit.lake_relocation.state import (
    Settings,
    control,
    previous,
    require,
    save,
)


def await_runs() -> None:
    deadline = time.monotonic() + 300
    active = [
        dg.DagsterRunStatus.QUEUED,
        dg.DagsterRunStatus.STARTING,
        dg.DagsterRunStatus.STARTED,
        dg.DagsterRunStatus.CANCELING,
    ]
    with dg.DagsterInstance.get() as instance:
        while instance.get_run_records(filters=dg.RunsFilter(statuses=active), limit=1):
            if time.monotonic() > deadline:
                raise TimeoutError(
                    "active runs have not drained; retry cutover after they finish"
                )
            time.sleep(2)


def disk_files(settings: Settings, owner: UUID) -> list[str]:
    with control(settings) as (admin, _):
        move = require(admin, settings, owner)
        if move.desired != "disk" or move.stage not in ("deploying", "testing"):
            raise ValueError("disk reader verification requires a pending disk cutover")
        _, paths = settings.catalog.inventory(settings.disk.root)
        return list(paths)


def arguments(argv: Sequence[str] | None) -> dict[str, object]:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("status")
    commands.add_parser("drain-runs")
    stage = commands.add_parser("prepare")
    stage.add_argument("side", choices=["disk", "bucket"])
    stage.add_argument("deployment", nargs="?")
    commands.add_parser("disk-files").add_argument("owner", type=UUID)
    for command in ("switch", "finish", "pause", "complete"):
        sub = commands.add_parser(command)
        sub.add_argument("owner", type=UUID)
        if command == "pause":
            sub.add_argument("running", choices=["yes", "no"])
            sub.add_argument("web", choices=["yes", "no"], nargs="?", default="yes")
            sub.add_argument("deployment", nargs="?", default="fixture")
    return cast(dict[str, object], vars(parser.parse_args(argv)))


def main(argv: Sequence[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO)
    args = arguments(argv)
    action = args["action"]
    env = os.environ
    if action == "drain-runs":
        await_runs()
        return
    if action == "disk-files":
        paths = disk_files(Settings(env), UUID(str(args["owner"])))
        sys.stdout.write(json.dumps(paths) + "\n")
        return
    if action == "prepare":
        result = prepare(
            env,
            "disk" if args["side"] == "disk" else "bucket",
            recover=True,
            deployment=cast(str | None, args.get("deployment")),
        )
    elif action == "status":
        settings = Settings(env)
        with control(settings) as (admin, _):
            result = previous(admin)
    else:
        owner = UUID(str(args["owner"]))
        if action == "switch":
            result = switch(env, owner)
        elif action == "finish":
            result = finish(env, owner)
        elif action == "pause":
            result = plan_pause(
                env,
                owner,
                (args["running"] == "yes", args["web"] == "yes"),
                str(args["deployment"]),
            )
        else:
            settings = Settings(env)
            with control(settings) as (admin, _):
                result = require(admin, settings, owner)
                if result.stage != "released":
                    raise ValueError("writer hold has not been released")
                result.stage = "complete"
                save(admin, result)
    sys.stdout.write((result.model_dump_json() if result else "null") + "\n")


if __name__ == "__main__":
    main()
