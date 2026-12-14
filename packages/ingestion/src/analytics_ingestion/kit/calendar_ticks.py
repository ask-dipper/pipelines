"""Compile the client's wall clock into Dagster schedules.

Dagster owns the switch, tick history, and the scheduler process. A change
of timing never changes a schedule's identity. A hold or excluded day skips
a tick instead of relying on a process to switch the schedule back on.
"""

import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from graphlib import CycleError, TopologicalSorter
from typing import cast
from zoneinfo import ZoneInfo

import dagster as dg
from analytics_client_config.calendars import Calendar, Window
from analytics_client_config.run_tags import (
    CALENDAR,
    DAILY_AUDIT_ROLE,
    DEPENDENCY_DAY,
    LOADS_RAW,
    SCHEDULE_ROLE,
    WEEKLY_AUDIT_ROLE,
)
from dagster._core.storage.tags import (
    BACKFILL_ID_TAG,
    RUN_KEY_TAG,
    SCHEDULE_NAME_TAG,
    SCHEDULED_EXECUTION_TIME_TAG,
)

from analytics_ingestion.kit.parse import json_object


def _field(values: set[int]) -> str:
    return ",".join(map(str, sorted(values)))


def _date_fields(rule: Window, shift: int) -> str:
    if rule.month_day is not None:
        # Shifts across a month boundary and first weekdays need a date check.
        if shift or rule.month_day == "firstWeekday":
            return "* * *"
        return f"{rule.month_day} * *"
    if len(rule.weekdays) == 7:
        return "* * *"
    return "* * " + _field({(day + shift) % 7 for day in rule.weekdays})


def _crons(calendar: Calendar) -> list[str]:
    # A Cartesian product of hours and minutes alone invents ticks, e.g.
    # 08:15 and 09:45 would also run at 08:45 and 09:15.
    clocks: dict[tuple[str, int], set[int]] = defaultdict(set)
    for rule in calendar.rules or ():
        if rule.enabled:
            for minute in rule.minutes:
                shift, when = divmod(minute + calendar.offset, 1440)
                hour, at = divmod(when, 60)
                clocks[_date_fields(rule, shift), hour].add(at)
    hours: dict[tuple[str, str], set[int]] = defaultdict(set)
    for (days, hour), minutes in clocks.items():
        hours[days, _field(minutes)].add(hour)
    return [f"{at} {_field(group)} {days}" for (days, at), group in hours.items()]


def _clock_ticks(cron: str, zone: str) -> list[str]:
    # Dagster's single-clock fast path only accounts for folds at 01-03.
    # Use its timezone-aware iterator for other fixed hours (e.g. Santiago
    # repeats 23:00). Disjoint month ranges keep exactly the same local ticks.
    minute, hour, day, _, weekday = cron.split()
    if (
        zone == "UTC"
        or not (hour.isdigit() and minute.isdigit())
        or hour in {"1", "2", "3"}
    ):
        return [cron]
    return [f"{minute} {hour} {day} {months} {weekday}" for months in ("1-6", "7-12")]


def dry_run(context: dg.ScheduleEvaluationContext) -> bool:
    # GraphQL scheduleDryRun passes no daemon tick id. ScheduleEvaluationContext
    # supplies a timestamp in its place. Unknown keys still obey automatic gates.
    at = context.scheduled_execution_time
    key = context.log_key
    return bool(at and key and key[-1] == at.strftime("%Y%m%d_%H%M%S"))


def _succeeded(instance: dg.DagsterInstance, job: str, local: datetime) -> bool:
    midnight = local.replace(hour=0, minute=0, second=0, microsecond=0)
    filters = dg.RunsFilter(job_name=job, updated_after=midnight.astimezone(UTC))
    for record in instance.get_run_records(filters=filters):
        run = record.dagster_run
        name = run.tags.get(SCHEDULE_NAME_TAG, "")
        if BACKFILL_ID_TAG in run.tags or name.endswith(
            ("_daily_audit_schedule", "_weekly_audit_schedule")
        ):
            continue
        if ":repair" in run.tags.get(RUN_KEY_TAG, ""):
            continue
        if run.status != dg.DagsterRunStatus.SUCCESS:
            return False
        ended = record.update_timestamp
        if record.end_time is not None:
            ended = datetime.fromtimestamp(record.end_time, UTC)
        return ended.astimezone(local.tzinfo).date() == local.date()
    return False


@dataclass(frozen=True)
class Timer:
    base: str
    reporting_zone: str
    calendar: Calendar | None

    @property
    def zone(self) -> str:
        return (
            self.calendar.zone
            if self.calendar and self.calendar.zone
            else self.reporting_zone
        )

    @property
    def cron(self) -> str | list[str]:
        if self.calendar is None:
            return self.base
        if self.calendar.after:
            return "* * * * *"
        times = [
            line
            for cron in _crons(self.calendar) or [self.base]
            for line in _clock_ticks(cron, self.zone)
        ]
        return times[0] if len(times) == 1 else times

    @property
    def tags(self) -> dict[str, str]:
        if self.calendar is None:
            return {CALENDAR: "{}"}
        return {
            CALENDAR: json.dumps(
                {
                    "cron": self.base,
                    "zone": self.reporting_zone,
                    "value": cast(object, json.loads(self.calendar.definition)),
                }
            )
        }

    def _local(self, context: dg.ScheduleEvaluationContext) -> datetime:
        at = context.scheduled_execution_time or datetime.now(UTC)
        return at.astimezone(ZoneInfo(self.zone))

    def _preset_matches(self, local: datetime) -> bool:
        """Only the presets produced by kit.dagster.cron, never arbitrary cron."""
        at, hour, *_ = self.base.split()
        if hour != "*" and local.hour != int(hour):
            return False
        minute, _, step = at.partition("-59/")
        return local.minute % int(step or 60) == int(minute)

    def _dependency_tags(self, local: datetime, name: str) -> dict[str, str]:
        return {DEPENDENCY_DAY: f"{name}:{local.date().isoformat()}"}

    def skip(
        self, context: dg.ScheduleEvaluationContext, name: str
    ) -> dg.SkipReason | None:
        rules = self.calendar
        if rules is None or dry_run(context):
            return None
        local = self._local(context)
        if rules.pause_until and local.astimezone(UTC) < rules.pause_until:
            return dg.SkipReason(f"Paused until {rules.pause_until.isoformat()}")
        if local.date() in rules.excluded:
            return dg.SkipReason("Excluded date")
        if rules.after:
            return self._waiting(context.instance, name, local)
        # Run a repeated civil minute once, at its later instant. Reject
        # Dagster's synthetic 03:00 tick for a nonexistent 02:xx minute.
        if local.replace(fold=1).utcoffset() != local.utcoffset():
            return dg.SkipReason("Waiting for the second occurrence")
        matches = (
            self._preset_matches(local)
            if rules.rules is None
            else rules.accepts(local - timedelta(minutes=rules.offset))
        )
        return None if matches else dg.SkipReason("Outside the configured windows")

    def _waiting(
        self, instance: dg.DagsterInstance, name: str, local: datetime
    ) -> dg.SkipReason | None:
        assert self.calendar is not None
        # Yesterday's inputs could have finished just before midnight. A new
        # date permits a new dispatch but never shortens the source's interval.
        today = self._dependency_tags(local, name)[DEPENDENCY_DAY]
        previous = self._dependency_tags(local - timedelta(days=1), name)[
            DEPENDENCY_DAY
        ]
        filters = dg.RunsFilter(tags={DEPENDENCY_DAY: [today, previous]})
        for record in instance.get_run_records(filters=filters, limit=1):
            tags = record.dagster_run.tags
            at = tags.get(SCHEDULED_EXECUTION_TIME_TAG)
            if tags[DEPENDENCY_DAY] == today:
                # The daemon reconciles an interrupted tick by run key only
                # after evaluation. It needs all requests for this same tick.
                if at == local.astimezone(UTC).isoformat():
                    return None
                return dg.SkipReason("Already dispatched for this local day")
            last = datetime.fromisoformat(at) if at else record.create_timestamp
            if local - last.astimezone(local.tzinfo) < timedelta(
                minutes=self.calendar.minimum_minutes
            ):
                return dg.SkipReason(
                    "Waiting for the minimum interval since yesterday's start"
                )
        for job in self.calendar.after:
            if not _succeeded(instance, job, local):
                return dg.SkipReason(f"Waiting for {job} to succeed today")
        return None

    def request(
        self, context: dg.ScheduleEvaluationContext, name: str, run: dg.RunRequest
    ) -> dg.RunRequest:
        if not self.calendar or not self.calendar.after or dry_run(context):
            return run
        tags = self._dependency_tags(self._local(context), name)
        return run.with_replaced_attrs(tags={**(run.tags or {}), **tags})


def _parents(timer: dg.ScheduleDefinition) -> list[str]:
    data = cast(object, json.loads(timer.tags.get(CALENDAR, "{}")))
    value = (json_object(data) or {}).get("value")
    parents = (json_object(value) or {}).get("after")
    if not isinstance(parents, list):
        return []
    return [name for name in cast(list[object], parents) if isinstance(name, str)]


def check_dependencies(loaded: dg.Definitions) -> None:
    """Check across connections, individual tables and pipes together."""
    graph: dict[str, set[str]] = defaultdict(set)
    required: set[str] = set()
    for timer in loaded.schedules or []:
        if isinstance(timer, dg.ScheduleDefinition) and (parents := _parents(timer)):
            required.update(parents)
            # Only regular runs can satisfy another schedule's inputs.
            if timer.tags.get(SCHEDULE_ROLE) not in (
                DAILY_AUDIT_ROLE,
                WEEKLY_AUDIT_ROLE,
            ):
                graph[timer.job_name].update(parents)
    if not required:
        return
    try:
        _ = tuple(TopologicalSorter(graph).static_order())
    except CycleError as error:
        raise ValueError(f"Schedule dependency cycle: {error.args[1]}") from None
    jobs = {
        job.name
        for job in loaded.jobs or []
        if LOADS_RAW.items() <= (job.tags or {}).items()
    }
    unknown = required - jobs
    if unknown:
        raise ValueError(f"Unknown upstream loads: {', '.join(sorted(unknown))}")
