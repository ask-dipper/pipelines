"""Derive Dagster run configuration from resolved Compose services."""

import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path, PurePosixPath
from typing import cast

# These are supplied by the launcher, not persisted in location metadata.
LAUNCHER_ENV = {
    "DAGSTER_POSTGRES_PASSWORD",
    "ANALYTICS_ENVIRONMENT",
    "DAGSTER_CURRENT_IMAGE",
}


def mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError("Expected a Compose mapping")
    entries = cast(dict[object, object], value)
    if not all(isinstance(key, str) for key in entries):
        raise ValueError("Expected string Compose keys")
    return cast(dict[str, object], entries)


def string(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("Expected a nonempty Compose string")
    return value


def _mount(
    name: str, raw: object, volumes: dict[str, object]
) -> tuple[str, PurePosixPath]:
    """One Compose mount as a Docker bind and its run-container target."""
    mount = mapping(raw)
    kind = string(mount.get("type"))
    source, target = string(mount.get("source")), string(mount.get("target"))
    if kind == "volume":
        if source not in volumes:
            raise ValueError(f"{name}: undeclared volume")
        source = string(mapping(volumes[source]).get("name"))
    elif kind != "bind":
        raise ValueError(f"{name}: unsupported run mount type")
    # Do not silently lose mount options in translation to Docker binds.
    options = mapping(mount.get(kind, {}))
    if set(options) - {"create_host_path"}:
        raise ValueError(f"{name}: unsupported run mount options")
    mode = "ro" if mount.get("read_only") else "rw"
    return f"{source}:{target}:{mode}", PurePosixPath(target)


def _mounted(raw: str, targets: list[PurePosixPath]) -> bool:
    """Whether an absolute path without ``..`` lies under a run-container mount."""
    path = PurePosixPath(raw)
    return (
        path.is_absolute()
        and ".." not in path.parts
        and any(path == target or target in path.parents for target in targets)
    )


def _forwarded(
    name: str, env: dict[str, object], targets: list[PurePosixPath]
) -> list[str]:
    """The service environment a run container receives, as KEY=value."""
    forwarded: list[str] = []
    for key, raw in env.items():
        if key in LAUNCHER_ENV:
            continue
        if not isinstance(raw, str):
            raise ValueError(f"{name}: {key} must have an explicit value")
        if key == "DUCKLAKE_DATA_PATH" and raw.startswith("s3://"):
            # A bucket root is forwarded to the run without a data mount.
            if not re.fullmatch(
                r"s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/(?:[A-Za-z0-9_-][A-Za-z0-9._-]*/)+",
                raw,
            ):
                raise ValueError(f"{name}: invalid DuckLake bucket root")
        elif raw and key.endswith(("_PATH", "_ROOT")) and not _mounted(raw, targets):
            raise ValueError(f"{name}: {key} requires a run-container mount")
        forwarded.append(f"{key}={raw}")
    return forwarded


def _binds(service: dict[str, object]) -> list[dict[str, object]]:
    mounts = service.get("volumes", [])
    if not isinstance(mounts, list):
        raise ValueError("expected a volume list")
    return [
        mapping(item)
        for item in cast(list[object], mounts)
        if mapping(item).get("type") == "bind"
    ]


def _source_key_mount(services: dict[str, object]) -> None:
    """Keep the host key outside the settings, client and other shared mounts."""
    ingestion = mapping(services.get("ingestion", {}))
    target = mapping(ingestion.get("environment", {})).get("ANALYTICS_SOURCE_KEY_PATH")
    if not target:
        return
    keys = [mount for mount in _binds(ingestion) if mount.get("target") == target]
    if len(keys) != 1 or keys[0].get("read_only") is not True:
        raise ValueError("ingestion needs a dedicated read-only source key mount")
    key = Path(string(keys[0].get("source"))).resolve()
    for service in services.values():
        for mount in _binds(mapping(service)):
            if mount is keys[0]:
                continue
            folder = Path(string(mount.get("source"))).resolve()
            if key.is_relative_to(folder):
                raise ValueError(
                    "keep SOURCE_SETTINGS_KEY_HOST_PATH separate from every other mount"
                )


def add_run_contexts(config: dict[str, object]) -> None:
    _source_key_mount(mapping(config.get("services", {})))
    volumes = mapping(config.get("volumes", {}))
    for name, value in mapping(config.get("services", {})).items():
        service = mapping(value)
        env = mapping(service.get("environment", {}))
        if "DAGSTER_CURRENT_IMAGE" not in env:
            continue
        if "DAGSTER_CONTAINER_CONTEXT" in env:
            raise ValueError(f"{name}: DAGSTER_CONTAINER_CONTEXT is generated")
        raw_mounts = service.get("volumes", [])
        if not isinstance(raw_mounts, list):
            raise ValueError(f"{name}: expected a volume list")
        binds = [_mount(name, raw, volumes) for raw in cast(list[object], raw_mounts)]
        targets = [target for _, target in binds]
        forwarded = _forwarded(name, env, targets)
        env["DAGSTER_CONTAINER_CONTEXT"] = json.dumps(
            {
                "docker": {
                    "env_vars": forwarded,
                    "container_kwargs": {
                        "labels": {"analytics/project": string(config.get("name"))},
                        "volumes": [mount for mount, _ in binds],
                    },
                }
            }
        )


def main() -> int:
    # Arguments before -- are Compose global options; the rest is the command.
    split = sys.argv.index("--")
    base = ["docker", "compose", *sys.argv[1:split]]
    result = subprocess.run(
        [*base, "--profile", "*", "config", "--format", "json"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        sys.stderr.write(result.stderr)
        return result.returncode
    try:
        # Compose escapes literal dollars in canonical output for reuse as input.
        # Decode that pass before embedding values inside the new JSON context.
        config = mapping(cast(object, json.loads(result.stdout.replace("$$", "$"))))
        add_run_contexts(config)
    except ValueError as error:
        print(f"Run configuration: {error}", file=sys.stderr)
        return 2
    # NamedTemporaryFile is owner-only. Escape dollars against a second Compose
    # interpolation pass; JSON encoding preserves quotes and embedded newlines.
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json") as rendered:
        _ = rendered.write(json.dumps(config).replace("$", "$$"))
        rendered.flush()
        return subprocess.call(
            [
                "docker",
                "compose",
                "--project-name",
                string(config.get("name")),
                "--env-file",
                sys.argv[sys.argv.index("--env-file") + 1],
                "-f",
                rendered.name,
                *sys.argv[split + 1 :],
            ]
        )


if __name__ == "__main__":
    sys.exit(main())
