"""Build and check ``contract.json``: what users of the toolkit may rely on.

Each package keeps a reviewed record of its part, and a test in that package
keeps the record equal to the code:

* ``packages/transformations/tests/fixtures/contract/staging.json``: every
  staging model with its columns and types.
* ``packages/ingestion/tests/fixtures/contract.json``: the coverage relation,
  the jobs that are safe to start by hand, which loads take history by day
  and how many days a run takes, the tags on schedules whose cadence
  client.yaml sets, the settings file of each source, and where a
  client's own pipes live with the jobs that check a draft and load a
  published pipe, the job that looks at a raw dataset, the job that lists
  a spreadsheet's tabs, and the jobs that delete what a source or a check wrote.
* ``packages/client-config/tests/fixtures/contract.json``: every setting
  ``client.yaml`` accepts.
* ``packages/transformations/tests/fixtures/contract/jobs.json``: the dbt jobs
  that are safe to start by hand, with their run settings.
* ``packages/transformations/tests/fixtures/contract/drop_jobs.json``: which
  of those dbt jobs delete, joined with ingestion's under ``drop_jobs``.
* ``packages/ingestion/tests/fixtures/lake_relocation.json``: the jobs,
  confirmation setting, bucket variable and host command that move a
  DuckLake between disk and a bucket.
* ``packages/ingestion/tests/fixtures/lake_backup.json``: how a DuckLake
  backup is configured and run.
* ``packages/client-config/tests/fixtures/ducklake_storage.json``: the
  settings for DuckLake data in a bucket.

``contract.json`` at the repository root joins them, so a release ships one
file. Raw tables are not in it: staging is what users read, and ``raw_look``
reads a raw dataset's tables from the warehouse. Joining committed
JSON files needs no package installed.

``python3 scripts/contract.py [repository root]`` fails when ``contract.json``
differs from the records. ``python3 scripts/contract.py --write`` rewrites it.
A change needs a CHANGELOG entry. Removing, renaming or retyping an entry
breaks users and needs a major version; a changed tuning value does not
(ADR 0076).
"""

import json
import re
import sys
from pathlib import Path
from typing import cast

from generated import main

CONTRACT = Path("contract.json")
RECORDS = {
    "ducklake_relocation": Path(
        "packages/ingestion/tests/fixtures/lake_relocation.json"
    ),
    "ducklake_backup": Path("packages/ingestion/tests/fixtures/lake_backup.json"),
    "ducklake_storage": Path(
        "packages/client-config/tests/fixtures/ducklake_storage.json"
    ),
    "client_config": Path("packages/client-config/tests/fixtures/contract.json"),
    "ingestion": Path("packages/ingestion/tests/fixtures/contract.json"),
    "staging": Path("packages/transformations/tests/fixtures/contract/staging.json"),
    "dbt_jobs": Path("packages/transformations/tests/fixtures/contract/jobs.json"),
    "dbt_drop_jobs": Path(
        "packages/transformations/tests/fixtures/contract/drop_jobs.json"
    ),
}
# Bump when the layout of contract.json itself changes.
FORMAT = 1
# A staging column as json.dumps prints it, over four lines.
COLUMN = re.compile(r'\{\n\s+("name": "[^"]*"),\n\s+("type": "[^"]*")\n\s+\}')


def _read(path: Path) -> dict[str, object]:
    try:
        value = cast(object, json.loads(path.read_text()))
    except OSError:
        raise ValueError(f"{path}: contract record is missing") from None
    if not isinstance(value, dict):
        raise ValueError(f"{path}: expected a JSON object")
    return cast(dict[str, object], value)


def build(root: Path) -> str:
    """The text ``contract.json`` must hold, from the records under ``root``."""
    ingestion = _read(root / RECORDS["ingestion"])
    client = _read(root / RECORDS["client_config"])
    contract = {
        "format": FORMAT,
        "ducklake_relocation": _read(root / RECORDS["ducklake_relocation"]),
        "ducklake_backup": _read(root / RECORDS["ducklake_backup"]),
        "ducklake_storage": _read(root / RECORDS["ducklake_storage"]),
        "staging": _read(root / RECORDS["staging"]),
        "coverage": ingestion["coverage"],
        "startable_jobs": ingestion["startable_jobs"],
        "schedule_tags": ingestion["schedule_tags"],
        "dbt_jobs": _read(root / RECORDS["dbt_jobs"]),
        "client_yaml": client,
        "secrets_folder": ingestion["secrets_folder"],
        "client_pipes": ingestion["client_pipes"],
        "raw_look": ingestion["raw_look"],
        "google_sheets_tabs": ingestion["google_sheets_tabs"],
        "drop_jobs": _drop_jobs(ingestion["drop_jobs"], root),
    }
    # Keep client_yaml.calendar readable, but print its identical copies
    # under client_yaml.blocks.<block>.$defs on one line each.
    definitions = {"calendar": client["calendar"]}
    expanded = json.dumps(definitions, indent=2).replace("\n", "\n        ")
    # A column takes one line too: the file stays below the 500 KB that a
    # commit accepts.
    text = COLUMN.sub(r"{\1, \2}", json.dumps(contract, indent=2))
    return (
        text.replace(f'"$defs": {expanded}', f'"$defs": {json.dumps(definitions)}')
        + "\n"
    )


def _drop_jobs(ingestion: object, root: Path) -> dict[str, object]:
    """Ingestion's drop jobs and the dbt ones, under one tag, by name."""
    if not isinstance(ingestion, dict):
        raise ValueError(f"{RECORDS['ingestion']}: drop_jobs is not an object")
    record = cast(dict[str, object], ingestion)
    jobs = record.get("jobs")
    if not isinstance(jobs, dict):
        raise ValueError(f"{RECORDS['ingestion']}: drop_jobs has no jobs")
    merged = {**cast(dict[str, object], jobs), **_read(root / RECORDS["dbt_drop_jobs"])}
    return {**record, "jobs": dict(sorted(merged.items()))}


ADVICE = (
    "Add a CHANGELOG entry. Removing, renaming or retyping an entry breaks "
    "users: bump the major version too.\n"
)

if __name__ == "__main__":
    sys.exit(
        main(
            "contract.py",
            lambda root: {str(CONTRACT): build(root)},
            sys.argv[1:],
            ADVICE,
        )
    )
