#!/usr/bin/env python3
"""Wait while a stack on this machine runs real work, so a check goes after it.

A check that runs beside a client's loads and dbt builds slows them down. Real
work is a Dagster run container, which carries the ``analytics/project`` label
(scripts/run_context.py), or a one-off Compose container of a stack's
``ingestion`` or ``transformations`` service, such as ``platform <target> dbt``.
Code-location servers, check containers and other containers are not.

This waits, up to ``--seconds`` or HEAVY_CHECKS_YIELD_SECONDS, while real work
runs, then prints ``idle`` when none runs or ``busy`` when it still does. A
check then starts either way, at low priority. ``--seconds 0`` only reports.
"""

import os
import subprocess
import sys
import time
from collections.abc import Callable, Mapping
from typing import Protocol

DEFAULT_SECONDS = 600
POLL_SECONDS = 15.0
# The queue holds its lock while this runs, so a hung Docker must not hold it.
PROBE_SECONDS = 10.0
# Enough for docker ps to answer, for the probe at the end of a wait.
PROBE_FLOOR_SECONDS = 2.0
RUN_LABEL = "analytics/project"
SERVICES = ("ingestion", "transformations")
FORMAT = "\t".join(
    [
        f'{{{{.Label "{RUN_LABEL}"}}}}',
        '{{.Label "com.docker.compose.project"}}',
        '{{.Label "com.docker.compose.service"}}',
        '{{.Label "com.docker.compose.oneoff"}}',
        "{{.Names}}",
    ]
)


class Clock(Protocol):
    def time(self) -> float: ...

    def sleep(self, seconds: float, /) -> None: ...


def active(listing: str) -> list[str]:
    """The real work in ``docker ps`` rows printed with FORMAT."""
    found: list[str] = []
    for row in listing.splitlines():
        fields = row.split("\t")
        if len(fields) != 5:
            continue
        run_project, project, service, oneoff, name = fields
        if run_project:
            found.append(f"{run_project}: run {name}")
        elif oneoff == "True" and service in SERVICES:
            found.append(f"{project}: {service} {name}")
    return found


def running_containers(timeout: float) -> str:
    """docker ps rows; a Docker that does not answer in time counts as unseen."""
    try:
        result = subprocess.run(
            ["docker", "ps", "--filter", "status=running", "--format", FORMAT],
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as error:
        raise OSError(
            f"docker ps gave no answer in {PROBE_SECONDS:g} seconds"
        ) from error
    if result.returncode:
        raise OSError(result.stderr.strip() or "docker ps failed")
    return result.stdout


def duration(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.0f} seconds"
    minutes = round(seconds / 60)
    return f"{minutes} minute{'' if minutes == 1 else 's'}"


def wait(
    seconds: float,
    list_containers: Callable[[float], str],
    clock: Clock,
    say: Callable[[str], None],
) -> bool:
    """Whether the machine is idle, after waiting up to ``seconds`` for it.

    ``list_containers`` takes the longest a probe may take. The first probe
    gets PROBE_SECONDS, so ``seconds`` 0 still looks once; later ones get the
    time left, at least PROBE_FLOOR_SECONDS, so the wait ends about on time.
    """
    deadline = clock.time() + seconds
    probe = PROBE_SECONDS
    shown: list[str] = []
    while True:
        try:
            work = active(list_containers(probe))
        except OSError as error:
            say(f"Cannot see this machine's containers, so not waiting: {error}")
            return True
        if not work:
            if shown:
                say("The runs finished; starting.")
            return True
        remaining = deadline - clock.time()
        if remaining <= 0:
            if seconds > 0:
                say(
                    f"Runs are still active after {duration(seconds)}; "
                    "starting at low priority."
                )
            return False
        if work != shown:
            verb = "Waiting up to" if not shown else "Still running, waiting up to"
            say(
                f"{verb} {duration(remaining)} for this machine's runs: "
                + ", ".join(work)
            )
            shown = work
        clock.sleep(min(POLL_SECONDS, remaining))
        probe = min(PROBE_SECONDS, max(deadline - clock.time(), PROBE_FLOOR_SECONDS))


def limit(argv: list[str], env: Mapping[str, str]) -> float:
    """The longest wait, from ``--seconds N`` or HEAVY_CHECKS_YIELD_SECONDS."""
    if argv[:1] == ["--seconds"] and len(argv) == 2:
        name, raw = "--seconds", argv[1]
    elif not argv:
        name = "HEAVY_CHECKS_YIELD_SECONDS"
        raw = env.get(name) or str(DEFAULT_SECONDS)
    else:
        raise ValueError("Usage: active_runs.py [--seconds N]")
    if not raw.isdigit():
        raise ValueError(f"{name} must be a whole number of seconds, not {raw!r}")
    return float(raw)


def main(
    argv: list[str],
    env: Mapping[str, str],
    list_containers: Callable[[float], str],
    clock: Clock,
) -> int:
    try:
        seconds = limit(argv, env)
    except ValueError as error:
        print(error, file=sys.stderr)
        return 2

    def say(message: str) -> None:
        print(message, file=sys.stderr, flush=True)

    idle = wait(seconds, list_containers, clock, say)
    print("idle" if idle else "busy")
    return 0


class MonotonicClock:
    """The system's clock, which a change to the date does not move."""

    def time(self) -> float:
        return time.monotonic()

    def sleep(self, seconds: float, /) -> None:
        time.sleep(seconds)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ, running_containers, MonotonicClock()))
