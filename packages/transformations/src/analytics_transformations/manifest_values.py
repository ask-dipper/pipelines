"""Parse dbt manifest JSON values and read data-test severities."""

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import cast


@dataclass(frozen=True, order=True)
class Problem:
    """One broken rule: the rule's module, the resource it is about, and what
    to change, as the rule says it."""

    rule: str
    node: str
    message: str


def mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError("Expected a JSON object")
    result: dict[str, object] = {}
    for key, item in cast(dict[object, object], value).items():
        if not isinstance(key, str):
            raise ValueError("Expected string object keys")
        result[key] = item
    return result


def sequence(value: object) -> tuple[object, ...]:
    if not isinstance(value, list):
        raise ValueError("Expected a JSON array")
    return tuple(cast(list[object], value))


def text(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Expected nonempty text")
    return value


def identifier(value: object) -> str:
    result = text(value)
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,254}", result):
        raise ValueError("Expected a lowercase unquoted identifier")
    return result


def checks_unique_key(test: dict[str, object], key: tuple[str, ...]) -> bool:
    """Whether a test is a ``unique_combination`` over exactly ``key``."""
    metadata = mapping(test.get("test_metadata", {}))
    if metadata.get("name") != "unique_combination":
        return False
    kwargs = mapping(metadata.get("kwargs", {}))
    if not isinstance(kwargs.get("columns"), list):
        return False
    names = tuple(identifier(item) for item in sequence(kwargs.get("columns")))
    return len(names) == len(key) and set(names) == set(key)


# dbt's defaults for the settings that decide when an error test fails. A
# test that changes one can pass whatever its model holds. warn_if decides
# only warnings, and a limit above zero still returns a failing row.
FAILS_WHEN: dict[str, object] = {
    "where": None,
    "fail_calc": "count(*)",
    "error_if": "!= 0",
}


def loosened(test: dict[str, object]) -> tuple[str, ...]:
    """The settings ``test`` changes from dbt's defaults, in ``FAILS_WHEN``,
    and a ``limit`` of zero, which returns no failing row."""
    config = mapping(test.get("config"))

    def spelled(value: object) -> object:
        return "".join(value.split()) if isinstance(value, str) else value

    changed = tuple(
        name
        for name, default in FAILS_WHEN.items()
        if spelled(config.get(name, default)) != spelled(default)
    )
    return (*changed, "limit") if config.get("limit") == 0 else changed


def check_blocking(test_id: str, test: dict[str, object]) -> bool:
    """Whether a test blocks the build: dbt's native severity is error, failing
    closed, and it fails as dbt's defaults say (``loosened``)."""
    severity = mapping(test.get("config")).get("severity")
    if not isinstance(severity, str) or severity.lower() not in ("error", "warn"):
        raise ValueError(f"{test_id}: severity must be error or warn")
    return severity.lower() == "error" and not loosened(test)


@dataclass(frozen=True)
class KeyTests:
    """Blocking tests attached to one model, by test id, and the tests on it
    that would block but for the settings they loosen."""

    not_null: frozenset[str]
    unique: frozenset[str]
    tests: dict[str, dict[str, object]]
    loose: dict[str, tuple[str, ...]]

    def note(self) -> str:
        """Why a loosened test does not count, or nothing."""
        return "".join(
            f"; {test_id} sets {', '.join(names)}, so it may never fail"
            for test_id, names in sorted(self.loose.items())
        )


def blocking_tests(model_id: str, tests: dict[str, dict[str, object]]) -> KeyTests:
    """Collect blocking tests on ``model_id`` and the columns they key."""
    not_null: set[str] = set()
    unique: set[str] = set()
    found: dict[str, dict[str, object]] = {}
    loose: dict[str, tuple[str, ...]] = {}
    for test_id, test in tests.items():
        depends = sequence(mapping(test.get("depends_on", {"nodes": []})).get("nodes"))
        if model_id not in depends:
            continue
        if not check_blocking(test_id, test):
            if names := loosened(test):
                loose[test_id] = names
            continue
        found[test_id] = test
        metadata = mapping(test.get("test_metadata", {}))
        column = mapping(metadata.get("kwargs", {})).get("column_name")
        if isinstance(column, str):
            if metadata.get("name") == "not_null":
                not_null.add(column)
            if metadata.get("name") == "unique":
                unique.add(column)
    return KeyTests(frozenset(not_null), frozenset(unique), found, loose)


def has_unique_check(found: KeyTests, key: tuple[str, ...]) -> bool:
    """Whether ``key`` has a blocking uniqueness test.

    One column needs ``unique``; a composite key needs a
    ``unique_combination`` test over exactly its columns.
    """
    if len(key) == 1:
        return key[0] in found.unique
    return any(checks_unique_key(test, key) for test in found.tests.values())


def read_json(path: Path) -> object:
    return cast(object, json.loads(path.read_text()))
