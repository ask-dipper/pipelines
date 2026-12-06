"""A check waits while a stack on this machine runs real work."""

import io
import os
import stat
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from active_runs import (
    DEFAULT_SECONDS,
    PROBE_FLOOR_SECONDS,
    PROBE_SECONDS,
    active,
    main,
    running_containers,
    wait,
)

# docker ps rows in active_runs.FORMAT: analytics/project, Compose project,
# Compose service, Compose one-off flag, container name.
RUN = "analytics-acme-development\t\t\t\tdagster-run-1234"
DBT = "\tanalytics-acme-development\ttransformations\tTrue\tacme-dbt-run-1"
LOAD = "\tanalytics-acme\tingestion\tTrue\tacme-load-run-1"
SERVER = "\tanalytics-acme\ttransformations\tFalse\tacme-transformations-1"
CHECK = "\tanalytics-other\tingestion-check\tTrue\tother-check-run-1"
UNRELATED = "\tsomething-else\tdb\t\tdb-1"


class Clock:
    """A clock that moves only when the wait sleeps."""

    def __init__(self) -> None:
        self.now: float = 0.0
        self.slept: list[float] = []

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


def listings(*rows: list[str]) -> "Listing":
    return Listing(["\n".join(row) for row in rows])


class Listing:
    """Successive docker ps outputs; the last one repeats."""

    def __init__(self, outputs: list[str]) -> None:
        self.outputs: list[str] = outputs
        self.calls: int = 0
        self.timeouts: list[float] = []

    def __call__(self, timeout: float) -> str:
        self.timeouts.append(timeout)
        self.calls += 1
        return self.outputs[min(self.calls, len(self.outputs)) - 1]


class ActiveWork(unittest.TestCase):
    def test_a_dagster_run_container_is_real_work(self) -> None:
        self.assertEqual(
            active(RUN), ["analytics-acme-development: run dagster-run-1234"]
        )

    def test_a_one_off_ingestion_or_transformations_container_is_real_work(
        self,
    ) -> None:
        self.assertEqual(
            active(f"{DBT}\n{LOAD}"),
            [
                "analytics-acme-development: transformations acme-dbt-run-1",
                "analytics-acme: ingestion acme-load-run-1",
            ],
        )

    def test_servers_checks_and_other_containers_are_not(self) -> None:
        self.assertEqual(active(f"{SERVER}\n{CHECK}\n{UNRELATED}\n"), [])


class Waiting(unittest.TestCase):
    def test_an_idle_machine_starts_at_once(self) -> None:
        clock = Clock()
        idle = wait(600, listings([SERVER]), clock, print)
        self.assertTrue(idle)
        self.assertEqual(clock.slept, [])

    def test_the_check_starts_when_the_runs_end(self) -> None:
        clock = Clock()
        said: list[str] = []
        idle = wait(
            600,
            listings([RUN], [RUN, DBT], [SERVER]),
            clock,
            said.append,
        )
        self.assertTrue(idle)
        self.assertEqual(len(clock.slept), 2)
        self.assertIn("dagster-run-1234", said[0])
        self.assertIn("starting", said[-1])

    def test_the_wait_ends_at_its_limit(self) -> None:
        clock = Clock()
        said: list[str] = []
        listing = listings([RUN])
        idle = wait(600, listing, clock, said.append)
        self.assertFalse(idle)
        self.assertLessEqual(clock.now, 600)
        self.assertGreaterEqual(clock.now, 600 - max(clock.slept))
        self.assertIn("low priority", said[-1])

    def test_probes_end_with_the_wait(self) -> None:
        clock = Clock()
        listing = listings([RUN])
        self.assertFalse(wait(20, listing, clock, lambda _: None))
        # Probes at 0, 15 and 20 seconds: the last two get the time left, or
        # the floor that lets docker ps answer.
        self.assertEqual(listing.timeouts, [PROBE_SECONDS, 5, PROBE_FLOOR_SECONDS])

    def test_no_time_reports_without_waiting(self) -> None:
        clock = Clock()
        said: list[str] = []
        self.assertFalse(wait(0, listings([RUN]), clock, said.append))
        self.assertEqual((clock.slept, said), ([], []))

    def test_docker_that_cannot_list_containers_waits_for_nothing(self) -> None:
        clock = Clock()
        said: list[str] = []

        def failing(_timeout: float) -> str:
            raise OSError("docker: not found")

        self.assertTrue(wait(600, failing, clock, said.append))
        self.assertEqual(clock.slept, [])
        self.assertIn("docker: not found", said[0])


class Probe(unittest.TestCase):
    def test_a_docker_that_does_not_answer_is_given_up_on(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            docker = Path(directory) / "docker"
            _ = docker.write_text("#!/bin/sh\nexec sleep 30\n")
            docker.chmod(docker.stat().st_mode | stat.S_IXUSR)
            path = f"{directory}{os.pathsep}{os.environ.get('PATH', '')}"
            with (
                mock.patch.dict(os.environ, {"PATH": path}),
                self.assertRaisesRegex(OSError, "no answer"),
            ):
                _ = running_containers(0.2)


class Command(unittest.TestCase):
    def run_main(self, argv: list[str], env: dict[str, str]) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(argv, env, listings([RUN]), Clock())
        return code, out.getvalue(), err.getvalue()

    def test_it_prints_whether_runs_are_still_active(self) -> None:
        code, out, _ = self.run_main(["--seconds", "0"], {})
        self.assertEqual((code, out), (0, "busy\n"))

    def test_the_limit_comes_from_the_environment(self) -> None:
        code, out, err = self.run_main([], {"HEAVY_CHECKS_YIELD_SECONDS": "30"})
        self.assertEqual((code, out), (0, "busy\n"))
        self.assertIn("30 seconds", err)

    def test_the_default_limit_is_bounded(self) -> None:
        self.assertGreater(DEFAULT_SECONDS, 0)
        self.assertLessEqual(DEFAULT_SECONDS, 15 * 60)

    def test_a_bad_limit_is_refused(self) -> None:
        for env in (
            {"HEAVY_CHECKS_YIELD_SECONDS": "soon"},
            {"HEAVY_CHECKS_YIELD_SECONDS": "-1"},
        ):
            code, out, err = self.run_main([], env)
            self.assertEqual((code, out), (2, ""))
            self.assertIn("HEAVY_CHECKS_YIELD_SECONDS", err)


if __name__ == "__main__":
    _ = unittest.main()
