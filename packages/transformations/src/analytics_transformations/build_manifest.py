"""Run dbt's parse callback with a build command's flags, never its executor.

Run in a separate process: dbt owns process-global flags and adapter state.
The pinned dbt CLI uses Click contexts for both the profile and Jinja flags.
"""

import sys
from typing import cast

from dbt.cli.main import build, cli, parse


def main() -> None:
    args = sys.argv[1:]
    with (
        cli.make_context("dbt", ["build"]) as parent,
        build.make_context("build", args.copy(), parent=parent) as context,
    ):
        context.obj = {"dbt_runner_command_args": ["build", *args]}
        _ = cast(object, parse.invoke(context))


if __name__ == "__main__":
    main()
