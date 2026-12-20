"""What renders a dbt project besides what dbt compares (ADR 0079).

dbt's ``state:modified`` misses a change of the settings that render into
SQL, such as a new named connection or another reporting time zone, of a
project's or a package's ``vars``, of a variable a file reads with
``env_var``, of the profile and of a ``DBT_`` variable that sets a flag. A
run whose settings differ from those a build was kept with reads no kept
build. Files and variables are kept as digests, so none is a secret.
"""

import hashlib
import json
import os
import re
from collections.abc import Iterable, Mapping
from importlib.metadata import version
from pathlib import Path

from analytics_transformations.client_dbt import (
    ENABLED_SOURCES,
    REPORTING_TIME_ZONE,
    TARGET,
    dbt_env,
)
from analytics_transformations.dbt_runs import Where

# The files that hold a project's vars, which dbt does not compare.
PROJECT_FILES = ("dbt_project.yml", "vars.yml")
# Each ``env_var`` call in a project's files, and the name it reads when that
# is the whole of a literal, quoted as in SQL or in a YAML string. A name that
# is not a literal cannot be compared.
ENV_VAR = re.compile(r"""\benv_var\s*\(\s*(?:(''|""|'|")(\w+)\1\s*(?=[,)]))?""")
RENDERED_FILES = (".sql", ".yml", ".yaml", ".py")
# dbt keeps variables with this prefix out of everything but the profile.
SECRET_PREFIX = "DBT_ENV_SECRET_"
NAMESPACE = "DBT_NAMESPACE"
# Where a run's files are: the profile is compared by its contents.
PER_RUN = frozenset(
    {
        NAMESPACE,
        "DBT_PROJECT_DIR",
        "DBT_PROFILES_DIR",
        "DBT_TARGET_PATH",
        "DBT_LOG_PATH",
    }
)
UNCOMPARABLE = "uncomparable"
# The flags no narrowed run may run under: one that makes dbt fail on a
# warning, such as a selector that matches nothing, which only a narrowed run
# has, and one that filters what a build runs by type, which a narrowed run's
# change listing does not. dbt lets no option undo them.
UNNARROWED = (
    "WARN_ERROR",
    "WARN_ERROR_OPTIONS",
    "RESOURCE_TYPES",
    "EXCLUDE_RESOURCE_TYPES",
)
UNNARROWED_VARIABLES = tuple(
    f"{prefix}{name}" for prefix in ("DBT_", "DBT_ENGINE_") for name in UNNARROWED
)
UNNARROWED_FLAGS = re.compile(
    r"\b(" + "|".join(name.lower() for name in UNNARROWED) + r")\b"
)
UNSET = ("", "0", "false", "f", "n", "no")
SKIPPED_FOLDERS = frozenset({"target", "logs"})
# The variables, beside the project's files, that change what dbt renders or
# where a relation is. DBT_NAMESPACE is left out: a check reads a build kept
# in another namespace.
RENDERING = (
    ENABLED_SOURCES,
    REPORTING_TIME_ZONE,
    TARGET,
    "ANALYTICS_TOOLKIT_DBT",
    "DBT_RAW_ROOT",
    "DUCKDB_PATH",
    "DUCKLAKE_CATALOG_HOST",
    "DUCKLAKE_CATALOG_PORT",
    "DUCKLAKE_CATALOG_DATABASE",
    "DUCKLAKE_DATA_PATH",
    "MOTHERDUCK_DATABASE",
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_SCHEMA",
)


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else ""


def _files(folder: Path) -> Iterable[tuple[str, Path]]:
    """Each file under ``folder`` by its path from ``folder``, installed and
    linked packages included, hidden folders and a dbt project's own
    artifact folders aside."""
    seen: set[str] = set()
    for root, folders, files in os.walk(folder, followlinks=True):
        real = os.path.realpath(root)
        if real in seen:
            folders[:] = []
            continue
        seen.add(real)
        project = "dbt_project.yml" in files
        artifacts: frozenset[str] = SKIPPED_FOLDERS if project else frozenset()
        folders[:] = [
            name
            for name in folders
            if name not in artifacts and not name.startswith(".")
        ]
        for name in files:
            path = Path(root) / name
            yield path.relative_to(folder).as_posix(), path


def _project_files(files: Mapping[str, Path]) -> str:
    """A digest of each ``PROJECT_FILES`` file of the projects and packages."""
    found = sorted(
        (key, _digest(path))
        for key, path in files.items()
        if path.name in PROJECT_FILES
    )
    return hashlib.sha256(json.dumps(found).encode()).hexdigest()


def _variables_read(
    env: Mapping[str, str], files: Mapping[str, Path], toolkit: Path
) -> str:
    """A digest of each variable ``files`` read with ``env_var`` and its value
    in ``env``, DBT_NAMESPACE and secrets aside, or ``UNCOMPARABLE`` when a
    call names its variable other than literally or a file outside ``toolkit`` reads
    DBT_NAMESPACE: only the toolkit's schema naming may tell a check's
    namespace from the one it reads. A file can read a variable while dbt
    parses or while it builds, so the files are read rather than what dbt
    noted while parsing."""
    names: set[str] = set()
    for path in files.values():
        if not path.name.endswith(RENDERED_FILES):
            continue
        read = _names(path)
        if read is None or (NAMESPACE in read and not _within(path, toolkit)):
            return UNCOMPARABLE
        # A profile may name the warehouse from a secret, which is not kept.
        if path.name == "profiles.yml" and any(map(_secret, read)):
            return UNCOMPARABLE
        names |= read
    names -= {NAMESPACE}
    read = sorted((name, env.get(name)) for name in names if not _secret(name))
    return hashlib.sha256(json.dumps(read).encode()).hexdigest()


def _secret(name: str) -> bool:
    return name.startswith(SECRET_PREFIX)


def _names(path: Path) -> set[str] | None:
    """The variables ``path`` reads with ``env_var``; None when a call names
    one other than literally."""
    names: set[str] = set()
    for match in ENV_VAR.finditer(path.read_text(errors="replace")):
        if match.group(2) is None:
            return None
        names.add(match.group(2))
    return names


def _dbt_variables(env: Mapping[str, str]) -> str:
    """A digest of the run's ``DBT_`` variables, which can set any dbt flag,
    such as one that builds every model empty; secrets and the ones that name
    where a run's files are, or its namespace, aside."""
    found = sorted(
        (name, value)
        for name, value in env.items()
        if name.startswith("DBT_")
        and name not in PER_RUN
        and not name.startswith(SECRET_PREFIX)
    )
    return hashlib.sha256(json.dumps(found).encode()).hexdigest()


def _within(path: Path, folder: Path) -> bool:
    return Path(os.path.realpath(path)).is_relative_to(os.path.realpath(folder))


def _unnarrowed(env: Mapping[str, str], project: Path) -> bool:
    """Whether the environment or the project's ``flags`` set one of
    ``UNNARROWED``, read loosely: a mention of the flag in the project
    counts."""
    variables = UNNARROWED_VARIABLES
    if any(env.get(name, "").strip().lower() not in UNSET for name in variables):
        return True
    path = project / "dbt_project.yml"
    found = path.is_file() and UNNARROWED_FLAGS.search(path.read_text())
    return bool(found)


def comparable(found: Mapping[str, str]) -> bool:
    """Whether a kept build may be read with ``found``, as ``settings``
    returns them: not when they read a variable they cannot name, nor under
    a flag in ``UNNARROWED``."""
    return found["env_var"] != UNCOMPARABLE and found["unnarrowed"] == "no"


def settings(env: Mapping[str, str], where: Where) -> dict[str, str]:
    """What renders ``where.project`` besides what dbt compares: the client
    settings ``analytics-dbt`` generates, the warehouse and raw files the
    profile and sources name, the profile, the dbt version and the ``DBT_``
    variables that set its flags, the ``dbt_project.yml`` and ``vars.yml``
    of the project, the toolkit and each package, whose ``vars`` dbt does not
    compare, and the variables their files read with ``env_var``. Files and
    variables are kept as digests, so none is a secret."""
    generated = dbt_env(env)
    project = where.project
    toolkit = Path(generated.get("ANALYTICS_TOOLKIT_DBT", "") or project)
    profiles = Path(generated.get("DBT_PROFILES_DIR", "") or project)
    files = {
        f"{label}/{name}": path
        for label, folder in (("project", project), ("toolkit", toolkit))
        for name, path in _files(folder)
    }
    # The profile can read where the warehouse is from any variable.
    profile = profiles / "profiles.yml"
    files |= {"profile/profiles.yml": profile} if profile.is_file() else {}
    return {
        **{name: generated.get(name, "") for name in RENDERING},
        "dbt": version("dbt-core"),
        "profile": _digest(profiles / "profiles.yml"),
        "dbt_variables": _dbt_variables(generated),
        "project_files": _project_files(files),
        "env_var": _variables_read(generated, files, toolkit),
        "unnarrowed": "yes" if _unnarrowed(generated, project) else "no",
    }
