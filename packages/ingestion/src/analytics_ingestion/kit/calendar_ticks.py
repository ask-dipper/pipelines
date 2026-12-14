"""Compile the client's wall clock into Dagster schedules.

Dagster owns the switch, tick history, and the scheduler process. A change
of timing never changes a schedule's identity. A hold or excluded day skips
a tick instead of relying on a process to switch the schedule back on.
"""

import json
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import cache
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


@cache
def _irregular_gaps(zone: str) -> frozenset[tuple[int, int, int]]:
    """Month, weekday and hour of gaps Dagster cannot advance to a valid tick.

    Its cron iterator handles jumps on the hour at 01:00–03:00. A jump
    at midnight or inside an hour can put a synthetic tick *after* the
    next real one. Sample the zone's recurring spring rule on either
    side of a reload, not the offset on the day the code happens to load.
    """
    tz = ZoneInfo(zone)
    start = datetime(datetime.now(UTC).year - 1, 1, 1, tzinfo=tz)
    gaps: set[tuple[int, int, int]] = set()
    for n in range(3 * 366):
        day = start + timedelta(days=n)
        if day.utcoffset() == day.replace(hour=12).utcoffset():
            continue
        for hour in range(4):
            first = day.replace(hour=hour)
            last = first.replace(minute=59)
            if hour and _missing(first) and _missing(last):
                continue
            if _missing(first) or _missing(last):
                gaps.add((day.month, day.isoweekday() % 7, hour))
    return frozenset(gaps)


def _missing(local: datetime) -> bool:
    return local.astimezone(UTC).astimezone(local.tzinfo) != local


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


def _window_ticks(crons: list[str], zone: str) -> list[str]:
    """Keep exact ticks for catch-up except on possible gap days.

    On those days the hourly iterator skips nonexistent minutes *before*
    merging the ticks. Timer.skip still tests the actual windows.
    """
    if zone == "UTC" or not crons:
        return crons
    hours = {int(h) for cron in crons for h in cron.split()[1].split(",")}
    gaps = {(m, d) for m, d, h in _irregular_gaps(zone) if h in hours}
    if not gaps:
        return [line for cron in crons for line in _clock_ticks(cron, zone)]
    minutes = _field({int(m) for cron in crons for m in cron.split()[0].split(",")})
    months = _field(set(range(1, 13)) - {m for m, _ in gaps})
    lines = [f"{minutes} * * {m} {d}" for m, d in sorted(gaps)]
    for cron in crons:
        at, hour, day, _, weekday = cron.split()
        lines.append(f"{at} {hour} {day} {months} {weekday}")
        days = set(range(7)) if weekday == "*" else set(map(int, weekday.split(",")))
        for month in sorted({m for m, _ in gaps}):
            other = {d for d in days if (month, d) not in gaps}
            if other:
                lines.append(f"{at} {hour} * {month} {_field(other)}")
    return lines


def dry_run(context: dg.ScheduleEvaluationContext) -> bool:
    # GraphQL scheduleDryRun passes no daemon tick id. ScheduleEvaluationContext
    # supplies a timestamp in its place. Unknown keys still obey automatic gates.
    at = context.scheduled_execution_time
    key = context.log_key
    return bool(at and key and key[-1] == at.strftime("%Y%m%d_%H%M%S"))


def _repair(run: dg.DagsterRun) -> bool:
    return run.tags.get(RUN_KEY_TAG, "").endswith(":repair")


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
        if _repair(run):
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
        crons = _crons(self.calendar)
        times = (
            _window_ticks(crons, self.zone)
            if crons
            else _clock_ticks(self.base, self.zone)
        )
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

    def needs_repair(self, context: dg.ScheduleEvaluationContext, name: str) -> bool:
        """Only automatic ticks issue separate repairs, once per dispatch."""
        if dry_run(context):
            return False
        if not self.calendar or not self.calendar.after:
            return True
        tags = self._dependency_tags(self._local(context), name)
        return not any(
            _repair(run) and run.status != dg.DagsterRunStatus.NOT_STARTED
            for run in context.instance.get_runs(filters=dg.RunsFilter(tags=tags))
        )

    def _waiting(
        self, instance: dg.DagsterInstance, name: str, local: datetime
    ) -> dg.SkipReason | None:
        assert self.calendar is not None
        # Yesterday's inputs could have finished just before midnight. A new
        # date permits a new dispatch but never shortens the source's interval.
        today = self._dependency_tags(local, name)[DEPENDENCY_DAY]
        _retire_unsubmitted(instance, name, today)
        runs = instance.get_runs(filters=dg.RunsFilter(tags={DEPENDENCY_DAY: today}))
        if runs:
            return _resume(instance, runs, local)
        previous = [
            self._dependency_tags(local - timedelta(days=days), name)[DEPENDENCY_DAY]
            for days in (1, 2)
        ]
        filters = dg.RunsFilter(tags={DEPENDENCY_DAY: previous})
        for record in instance.get_run_records(filters=filters, limit=1):
            tags = record.dagster_run.tags
            at = tags.get(SCHEDULED_EXECUTION_TIME_TAG)
            last = datetime.fromisoformat(at) if at else record.create_timestamp
            if local.astimezone(UTC) - last.astimezone(UTC) < timedelta(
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
        suffix = ":repair" if (run.run_key or "").endswith(":repair") else ""
        return run.with_replaced_attrs(
            run_key=tags[DEPENDENCY_DAY] + suffix, tags={**(run.tags or {}), **tags}
        )


def _retire_unsubmitted(instance: dg.DagsterInstance, name: str, today: str) -> None:
    # A restart can discard the final poll of the previous local day.
    # That day's inputs have expired; a never-submitted request cannot be
    # resumed and would keep the job busy forever. Never touch queued work.
    filters = dg.RunsFilter(
        statuses=[dg.DagsterRunStatus.NOT_STARTED], tags={SCHEDULE_NAME_TAG: name}
    )
    for run in instance.get_runs(filters=filters):
        key = run.tags.get(DEPENDENCY_DAY, "")
        if key.startswith(f"{name}:") and key < today:
            _ = instance.report_run_canceled(run)


def _resume(
    instance: dg.DagsterInstance, runs: Sequence[dg.DagsterRun], local: datetime
) -> dg.SkipReason | None:
    # The daemon may discard all but the latest due tick after a restart.
    # It looks up existing requests by schedule, scheduled instant and run
    # key. Associate only never-submitted requests with the recovering tick:
    # the daemon then queues the original run ID, selection and partition range.
    if any(
        not _repair(r) and r.status != dg.DagsterRunStatus.NOT_STARTED for r in runs
    ):
        return dg.SkipReason("Already dispatched for this local day")
    at = local.astimezone(UTC).isoformat()
    for run in runs:
        if (
            run.status == dg.DagsterRunStatus.NOT_STARTED
            and run.tags.get(SCHEDULED_EXECUTION_TIME_TAG) != at
        ):
            instance.add_run_tags(run.run_id, {SCHEDULED_EXECUTION_TIME_TAG: at})
    return None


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
