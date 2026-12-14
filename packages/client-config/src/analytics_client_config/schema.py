"""JSON Schema helpers for source and pipe blocks in client.yaml (ADR 0049)."""

from typing import cast

from analytics_client_config.calendars import AT, PAUSE_UNTIL
from analytics_client_config.lanes import PIPE_LANE, Cadence, in_lane
from analytics_client_config.schedules import TIMED, AuditSlot, Rules

type Schema = dict[str, object]

NAME_PATTERN = r"^[a-z][a-z0-9_]*$"
COLUMN_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*$"
DAY_PATTERN = r"^\d{4}-\d{2}-\d{2}$"


def text_schema(pattern: str, description: str) -> Schema:
    return {"type": "string", "pattern": pattern, "description": description}


def day_schema(description: str) -> Schema:
    return text_schema(DAY_PATTERN, f"{description} A date, YYYY-MM-DD.")


def object_schema(
    properties: dict[str, Schema], required: tuple[str, ...] = (), *, empty: bool
) -> Schema:
    """A mapping of exactly these settings. ``empty`` also allows no value at
    all, as ``roster:`` lists a source with nothing set."""
    schema: Schema = {
        "type": ["object", "null"] if empty else "object",
        "additionalProperties": False,
        "properties": properties,
    }
    if required:
        schema["required"] = list(required)
    return schema


_CALENDAR: Schema = {"$ref": "#/$defs/calendar"}


def calendar_schema() -> Schema:
    """Shared by refreshes and audits, including those on individual tables."""
    clock: Schema = {"type": "string", "pattern": f"^{AT.pattern}$"}
    window = object_schema(
        {
            "start": clock,
            "end": {"anyOf": [clock, {"const": "24:00"}]},
            "everyMinutes": {"type": "integer", "minimum": 1, "maximum": 1440},
            "weekdays": {
                "type": "array",
                "minItems": 1,
                "maxItems": 7,
                "uniqueItems": True,
                "items": {"type": "integer", "minimum": 1, "maximum": 7},
            },
            "monthDay": {
                "oneOf": [
                    {"type": "integer", "minimum": 1, "maximum": 31},
                    {"const": "firstWeekday"},
                ]
            },
            "enabled": {"type": "boolean"},
        },
        ("start",),
        empty=False,
    )
    window["dependentRequired"] = {"end": ["everyMinutes"]}
    window["not"] = {"required": ["monthDay", "weekdays"]}
    schema = object_schema(
        {
            "rules": {"type": "array", "maxItems": 32, "items": window},
            "zone": {"type": "string", "pattern": "^(UTC|[^/]+/.+)$"},
            "pauseUntil": {
                "type": "string",
                "format": "date-time",
                "pattern": f"^{PAUSE_UNTIL.pattern}$",
            },
            "offsetMinutes": {"type": "integer", "minimum": -10080, "maximum": 10080},
            "except": {
                "type": "array",
                "minItems": 1,
                "maxItems": 366,
                "items": {"type": "string", "pattern": DAY_PATTERN},
            },
            "after": {
                "type": "array",
                "minItems": 1,
                "maxItems": 32,
                "uniqueItems": True,
                "items": {"type": "string", "pattern": "^[a-zA-Z0-9_]+$"},
            },
        },
        empty=False,
    )
    schema["minProperties"] = 1
    schema["dependentRequired"] = {"offsetMinutes": ["rules"]}
    schema["not"] = {"required": ["after", "rules"]}
    return schema


def _audit_slot_schema(slot: AuditSlot) -> Schema:
    when = "daily audit" if slot == "daily" else "Sunday weekly audit"
    at = text_schema(
        f"^{AT.pattern}$",
        f"The time of day the {when} starts, in the reporting time zone, "
        'on the 24-hour clock, such as "04:00". Unset, the toolkit picks it.',
    )
    calendar = _CALENDAR
    if slot == "weekly":
        calendar = {**_CALENDAR, "not": {"required": ["after"]}}
    return object_schema({"at": at, "calendar": calendar}, empty=False)


def timed_schema(
    cadences: tuple[Cadence, ...],
    description: str,
    *,
    audits: tuple[AuditSlot, ...] = (),
) -> Schema:
    """A ``schedule`` block: ``refresh`` among ``cadences``, optional ``at``
    when daily or weekly (ADR 0063), and optional ``audits`` time overrides
    for applicable audit slots (ADR 0077)."""
    refresh_prop: Schema = {"enum": list(cadences), "description": description}
    at = text_schema(
        f"^{AT.pattern}$",
        "The time of day a daily or weekly run starts, in the reporting time "
        'zone, on the 24-hour clock, such as "00:00". Unset, the toolkit picks it.',
    )
    properties: dict[str, Schema] = {
        "refresh": refresh_prop,
        "at": at,
        "calendar": _CALENDAR,
    }
    if audits:
        properties["audits"] = object_schema(
            {slot: _audit_slot_schema(slot) for slot in audits}, empty=False
        )
    schema = object_schema(properties, ("refresh",), empty=False)
    rules: list[Schema] = []
    untimed = [cadence for cadence in cadences if cadence not in TIMED]
    if untimed:
        rules.append(
            {
                "if": {"properties": {"refresh": {"enum": untimed}}},
                "then": {"not": {"required": ["at"]}},
            }
        )
    timed = [cadence for cadence in cadences if cadence in TIMED]
    if "daily" in audits and timed:
        rules.append(
            {
                "if": {"properties": {"refresh": {"enum": timed}}},
                "then": {"properties": {"audits": {"not": {"required": ["daily"]}}}},
            }
        )
    if len(rules) == 1:
        schema.update(rules[0])
    elif rules:
        schema["allOf"] = rules
    return schema


def schedule_schema(rules: Rules) -> Schema:
    return timed_schema(
        in_lane(rules.lane),
        "How often the load runs, no faster than the source's lane.",
        audits=rules.audits,
    )


def refreshed_schema(rules: Rules) -> Schema:
    """A source of snapshot tables: an optional schedule without a start."""
    return object_schema({"schedule": schedule_schema(rules)}, empty=True)


def windowed_schema(rules: Rules, first_day: str) -> Schema:
    """A source set by its first day and a schedule without a start."""
    extra: dict[str, Schema] = {}
    if rules.history_trim:
        extra["retain_from"] = day_schema(
            "The earliest date retained by a confirmed history trim, in the "
            "reporting time zone. The history start cannot be earlier than this date."
        )
    return object_schema(
        {
            "history_start": day_schema(first_day),
            "schedule": schedule_schema(rules),
            **extra,
        },
        ("history_start",),
        empty=False,
    )


TABLE_SCHEMA: Schema = {
    "type": ["object", "null"],
    "additionalProperties": False,
    "properties": {
        "window_column": text_schema(
            COLUMN_PATTERN,
            "The date or timestamp column a load's window filters. "
            "Leave the table empty to read it in full and replace it.",
        ),
        "primary_key": {
            "type": "array",
            "minItems": 1,
            "items": {"type": "string", "pattern": COLUMN_PATTERN},
            "description": "The columns that name a row; windowed rows merge on them.",
        },
        "prune_deletes": {
            "type": "boolean",
            "description": "Read every key of a windowed table to remove rows "
            "deleted at the source (default true). Turn it off for a table too "
            "large to list in full; deleted rows then stay in raw.",
        },
        "keep_history": {
            "type": "boolean",
            "description": "Keep every read of a snapshot, each stamped with "
            "_snapshot_at, instead of replacing the last.",
        },
    },
    "dependentRequired": {
        "window_column": ["primary_key"],
        "primary_key": ["window_column"],
        "prune_deletes": ["window_column"],
    },
    "not": {"type": "object", "required": ["window_column", "keep_history"]},
}

TABLES_SCHEMA: Schema = {
    "type": "object",
    "minProperties": 1,
    "propertyNames": {"pattern": NAME_PATTERN},
    "additionalProperties": TABLE_SCHEMA,
    "description": "Each table or view to load, by its source name.",
}


_NO_AUDITS: Schema = {"not": {"required": ["audits"]}}
_NO_WEEKLY_AUDIT: Schema = {"properties": {"audits": {"not": {"required": ["weekly"]}}}}


def tables_schema(rules: Rules) -> Schema:
    """``TABLES_SCHEMA``, with an optional per-table ``schedule`` under the
    source's ``rules``."""
    props = cast(dict[str, Schema], TABLE_SCHEMA["properties"])
    table_with_schedule: Schema = {
        **TABLE_SCHEMA,
        "properties": {**props, "schedule": schedule_schema(rules)},
        # A table's schedule times only the audits the table has: none for a
        # snapshot, no weekly one where no keys are listed to prune with.
        "allOf": [
            {
                "if": {"not": {"required": ["window_column"]}},
                "then": {"properties": {"schedule": _NO_AUDITS}},
            },
            {
                "if": {
                    "required": ["prune_deletes"],
                    "properties": {"prune_deletes": {"const": False}},
                },
                "then": {"properties": {"schedule": _NO_WEEKLY_AUDIT}},
            },
        ],
    }
    return {**TABLES_SCHEMA, "additionalProperties": table_with_schedule}


PIPE_SCHEMA: Schema = object_schema(
    {
        "schedule": timed_schema(
            in_lane(PIPE_LANE), "How often the pipe loads, hourly at the fastest."
        )
    },
    empty=True,
)
