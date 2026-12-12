"""The host side of the DuckLake contract records equals Compose and the commands.

Each package's own test holds its record to the Python that reads a variable.
A host variable is read only by ``deploy/compose/ducklake.yaml`` and a host
command only by ``scripts/platform``; no package's check sees either file.
"""

import json
import re
import unittest
from pathlib import Path
from typing import cast

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = (ROOT / "deploy/compose/ducklake.yaml").read_text()
# A host file bound read-only into the containers, by where it is mounted.
HOST_FILES = {
    target: name
    for name, target in cast(
        list[tuple[str, str]],
        re.findall(r"source: \$\{(\w+):-/dev/null\}\n\s+target: (\S+)", COMPOSE),
    )
}


def record(path: str) -> dict[str, str]:
    return cast(dict[str, str], json.loads((ROOT / path).read_text()))


def mounted(variable: str) -> str:
    """The host variable naming the file a container reads through ``variable``."""
    (target,) = set(
        cast(list[str], re.findall(rf"^\s+{variable}: (/\S+)$", COMPOSE, re.MULTILINE))
    )
    return HOST_FILES[target]


class LakeContract(unittest.TestCase):
    def assert_passed_through(self, variable: str) -> None:
        self.assertIn(f"{variable}: ${{{variable}:-", COMPOSE)

    def test_backup_variables_reach_the_containers(self) -> None:
        backup = record("packages/ingestion/tests/fixtures/lake_backup.json")
        self.assertEqual(
            backup["archive_credentials_host_env"],
            mounted(backup["archive_credentials_env"]),
        )
        for key in (
            "archive_uri_env",
            "schedule_utc_env",
            "retention_days_env",
            "freshness_hours_env",
        ):
            self.assert_passed_through(backup[key])

    def test_storage_variables_reach_the_containers(self) -> None:
        storage = record("packages/client-config/tests/fixtures/ducklake_storage.json")
        self.assertEqual(
            storage["settings_host_file_env"], mounted(storage["settings_file_env"])
        )
        self.assert_passed_through(storage["location_env"])

    def test_the_move_has_its_bucket_and_host_command(self) -> None:
        move = record("packages/ingestion/tests/fixtures/lake_relocation.json")
        self.assert_passed_through(move["bucket_env"])
        command = ROOT / "scripts/platform.d" / f"{move['host_command']}.sh"
        (targets,) = cast(
            list[str],
            re.findall(r"^# targets: (.+)$", command.read_text(), re.MULTILINE),
        )
        self.assertIn("development", targets.split())

    def test_postgres_raises_max_locks_per_transaction(self) -> None:
        self.assertIn("max_locks_per_transaction=", COMPOSE)


if __name__ == "__main__":
    unittest.main()
