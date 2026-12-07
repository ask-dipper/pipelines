"""Operator entry point, also usable by a freshness monitor on another host."""

import argparse
import os
import sys
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast
from uuid import UUID, uuid4

from analytics_ingestion.backup.catalog import Catalog, exclusive, release
from analytics_ingestion.backup.generations import fresh
from analytics_ingestion.backup.operations import backup, days, restore
from analytics_ingestion.backup.store import backup_store


def check() -> UUID:
    with TemporaryDirectory() as work:
        age = timedelta(hours=days(os.environ, "DUCKLAKE_BACKUP_MAX_AGE_HOURS"))
        return fresh(backup_store(os.environ), age, Path(work)).generation


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("backup")
    commands.add_parser("freshness")
    recovery = commands.add_parser("recover-hold")
    recovery.add_argument("owner", type=UUID)
    restore_command = commands.add_parser("restore")
    restore_command.add_argument("generation", type=UUID)
    restore_command.add_argument(
        "parent", help="separate disk directory or s3://bucket/prefix/"
    )
    args = cast(dict[str, object], vars(parser.parse_args()))
    if args["command"] == "freshness":
        sys.stdout.write(f"{check()}\n")
    elif args["command"] == "backup":
        owner = uuid4()
        sys.stdout.write(f"Backup hold owner {owner}\n")
        sys.stdout.flush()
        sys.stdout.write(f"{backup(os.environ, owner).generation}\n")
    elif args["command"] == "recover-hold":
        with exclusive(Catalog(os.environ)) as admin:
            release(admin, UUID(str(args["owner"])))
    else:
        database, root = restore(
            os.environ, UUID(str(args["generation"])), str(args["parent"])
        )
        sys.stdout.write(
            f"DUCKLAKE_CATALOG_DATABASE={database}\nDUCKLAKE_DATA_PATH={root}\n"
        )


if __name__ == "__main__":
    main()
