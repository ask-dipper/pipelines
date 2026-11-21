"""Run ``dbt build`` for a Dagster job, through ``analytics-dbt``.

dbt reads the client's settings from client.yaml, writes its artifacts to a
folder the caller chooses, and runs with usage tracking off. A failed or
too-long build raises with a message that holds no output of the build's own;
dbt's output goes to the run's logs."""

import subprocess
from collections.abc import Mapping
from pathlib import Path

from analytics_transformations.client_dbt import executable

TIMEOUT_SECONDS = 3 * 60 * 60


def build_command(env: Mapping[str, str], project: Path, target: Path) -> list[str]:
    return [
        executable("analytics-dbt"),
        "build",
        "--project-dir",
        str(project),
        "--profiles-dir",
        env.get("DBT_PROFILES_DIR", str(project)),
        "--target-path",
        str(target),
        "--no-partial-parse",
    ]


def dbt_build(
    env: Mapping[str, str], project: Path, namespace: str, target: Path
) -> None:
    """Build ``project`` into ``namespace``; ``target`` receives dbt's
    artifacts, ``run_results.json`` among them, even when the build fails."""
    run_env = {
        **env,
        "DBT_NAMESPACE": namespace,
        "DBT_LOG_PATH": str(target / "logs"),
        "DO_NOT_TRACK": "1",
    }
    try:
        _ = subprocess.run(
            build_command(env, project, target),
            env=run_env,
            timeout=TIMEOUT_SECONDS,
            check=True,
        )
    except subprocess.CalledProcessError as error:
        message = f"dbt build failed with exit code {error.returncode}"
        raise RuntimeError(message) from None
    except subprocess.TimeoutExpired:
        message = f"dbt build ran longer than {TIMEOUT_SECONDS} seconds"
        raise RuntimeError(message) from None
