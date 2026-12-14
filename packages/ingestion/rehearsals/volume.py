"""Offline ingestion comparison. Run in the Linux check image, not against a client."""

import argparse
import json
import os
import resource
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

WORKLOADS = ("events", "orders", "keys")


def measure(workload: str, units: int, baseline: bool) -> None:
    from tests.volume import SEED, exercise

    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        stop = threading.Event()
        high = 0

        def sample() -> None:
            nonlocal high
            while not stop.is_set():
                size = 0
                for path in root.rglob("*"):
                    try:
                        if path.is_file():
                            size += path.stat().st_size
                    except FileNotFoundError:
                        continue  # The package committed during this sample.
                high = max(size, high)
                if high > 2**31:
                    os._exit(75)
                _ = stop.wait(0.05)

        worker = threading.Thread(target=sample)
        worker.start()
        began = time.monotonic()
        try:
            steps = exercise(root, workload, units, baseline)
        finally:
            stop.set()
            worker.join()
        _ = sys.stdout.write(
            json.dumps(
                {
                    "workload": workload,
                    "units": units,
                    "baseline": baseline,
                    "seed": SEED,
                    "elapsed_ms": round((time.monotonic() - began) * 1000),
                    "rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    "workspace_bytes": high or None,
                    "steps": steps,
                }
            )
            + "\n"
        )


class Options(argparse.Namespace):
    units: int = 100
    workload: str | None = None
    worker: str | None = None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    _ = parser.add_argument("--units", type=int, default=100)
    _ = parser.add_argument("--workload", choices=WORKLOADS)
    _ = parser.add_argument(
        "--worker", choices=["baseline", "candidate"], help=argparse.SUPPRESS
    )
    args = parser.parse_args(namespace=Options())
    if not 1 <= args.units <= (200 if args.worker else 100):
        parser.error("choose 1 to 100 units; the second run doubles that")
    if args.worker:
        assert args.workload
        measure(args.workload, args.units, args.worker == "baseline")
        return
    for workload in [args.workload] if args.workload else WORKLOADS:
        for units in (args.units, args.units * 2):
            for pair in range(3):
                order = ("baseline", "candidate")
                for version in order if pair % 2 == 0 else reversed(order):
                    _ = subprocess.run(
                        [
                            sys.executable,
                            "-m",
                            "rehearsals.volume",
                            "--workload",
                            workload,
                            "--units",
                            str(units),
                            "--worker",
                            version,
                        ],
                        timeout=480,
                        check=True,
                    )


if __name__ == "__main__":
    main()
