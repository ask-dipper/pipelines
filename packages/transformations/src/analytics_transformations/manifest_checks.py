"""Run every parsed-manifest rule as one gate.

The package check runs it on each parsed manifest variant:

- ADR 0022 layers, names and physical schemas (``layer_dependencies``);
- model declarations and documentation (``model_declarations``);
- output column meanings (``column_declarations``);
- PII decisions and the reviewed source inventory (``pii``).

Each rule governs the root project, which is the toolkit's or a client's dbt
project, and the toolkit package it installs (``governed_projects``).

Every rule runs, and the gate reports every problem at once, so a draft is
fixed in one pass rather than one check per problem.

``check_compiled`` checks what each compiled model reads
(``compiled_reads``), on the manifest a build writes.

Run after ``dbt parse``, with the namespace the manifest was parsed with:

    DBT_NAMESPACE=check python -m analytics_transformations.manifest_checks \
        dbt/target/manifest.json
"""

import os
import sys
from pathlib import Path

from analytics_transformations.column_declarations import column_problems
from analytics_transformations.compiled_reads import compiled_read_problems
from analytics_transformations.layer_dependencies import (
    check,
    governed_projects,
    parse_manifest,
)
from analytics_transformations.manifest_values import Problem, read_json
from analytics_transformations.model_declarations import (
    declaration_problems,
    documentation_problems,
)
from analytics_transformations.pii import pii_problems


class ManifestProblems(ValueError):
    """The manifest broke one or more rules; ``problems`` lists every one."""

    def __init__(self, problems: list[Problem]) -> None:
        self.problems: tuple[Problem, ...] = tuple(problems)
        count = len(problems)
        heading = (
            "1 model check failed" if count == 1 else f"{count} model checks failed"
        )
        super().__init__(f"{heading}: " + "; ".join(p.message for p in problems))


def manifest_problems(data: object, *, namespace: str) -> list[Problem]:
    """Every broken rule in the manifest, rule by rule, in a stable order."""
    layers = [
        Problem("layers", violation.resource, f"Naming/layer violation: {violation}")
        for violation in check(
            parse_manifest(data), governed_projects(data), namespace=namespace
        )
    ]
    return [
        *layers,
        *declaration_problems(data),
        *column_problems(data),
        *documentation_problems(data),
        *pii_problems(data),
    ]


def check_manifest(data: object, *, namespace: str) -> None:
    """Raise ManifestProblems listing every failed rule."""
    problems = manifest_problems(data, namespace=namespace)
    if problems:
        raise ManifestProblems(problems)


def check_compiled(data: object, *, state: object = None) -> None:
    """Raise ManifestProblems for each compiled model read that bypasses
    ``ref()`` and ``source()`` (``compiled_reads``). Run on the manifest a
    build or compile writes: a parse compiles nothing. ``state`` is the
    manifest a build that deferred (``--defer``) read the rest from."""
    problems = compiled_read_problems(data, state=state)
    if problems:
        raise ManifestProblems(problems)


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(
            "Usage: DBT_NAMESPACE=<namespace> "
            "python -m analytics_transformations.manifest_checks MANIFEST"
        )
    check_manifest(read_json(Path(sys.argv[1])), namespace=os.environ["DBT_NAMESPACE"])
    print("Manifest checks passed")


if __name__ == "__main__":
    main()
