"""One Loop Returns snapshot: fetch every window, validate, then load atomically.

Completed windows are staged with native dlt checkpoints. A failed or guarded
run leaves the published snapshot in place and resumes the unfinished candidate.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.writes import Writes, open_writes
from analytics_ingestion.loop_returns.checkpoint import Checkpoint, restore
from analytics_ingestion.loop_returns.client import (
    HttpGet,
    LoopReturnsClient,
    urllib_get,
)
from analytics_ingestion.loop_returns.contract import to_row
from analytics_ingestion.loop_returns.dlt_load import (
    candidate_count,
    candidate_rows,
    pipeline,
    published_result,
    removed_count,
    run_snapshot,
    stage_window,
)
from analytics_ingestion.loop_returns.errors import GuardError
from analytics_ingestion.loop_returns.settings import SOURCE, LoopSettings
from analytics_ingestion.loop_returns.snapshot import Window, windows

Progress = Callable[[dict[str, object]], None]


@dataclass(frozen=True)
class LoadReport:
    snapshot_id: str
    shop_id: str
    rows: int
    removed: int
    windows: int
    requests: int
    splits: int
    snapshot_end: datetime
    completed_at: datetime

    def metadata(self) -> dict[str, str | int]:
        """Dagster-ready metadata; counts make a shrinking snapshot visible."""
        return {
            "snapshot_id": self.snapshot_id,
            "rows": self.rows,
            "removed": self.removed,
            "windows": self.windows,
            "requests": self.requests,
            "splits": self.splits,
            "snapshot_end": self.snapshot_end.isoformat(),
        }


# The largest window a run may plan.
MAX_WINDOW_HOURS = 168


def utc_now() -> datetime:
    return datetime.now(UTC)


def load_snapshot(
    settings: LoopSettings,
    *,
    transport: HttpGet = urllib_get,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], datetime] = utc_now,
    end: datetime | None = None,
    window_hours: int = MAX_WINDOW_HOURS,
    progress: Progress | None = None,
    restart_candidate: bool = False,
) -> LoadReport:
    settings.target.root.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (settings.target.root / "snapshot.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise GuardError("Loop snapshot is already running") from None
        return _load_snapshot(
            settings,
            transport=transport,
            sleep=sleep,
            clock=clock,
            end=end,
            window_hours=window_hours,
            progress=progress,
            restart_candidate=restart_candidate,
        )


def _scope(settings: LoopSettings, hours: int, end: datetime | None) -> str:
    # Keep these inputs fixed: a changed scope stops an unfinished snapshot.
    target = settings.target
    identity = (
        str(target.duckdb_path.resolve())
        if target.warehouse is None
        else "/".join(target.identity)
    )
    values = [
        settings.environment,
        settings.shop_id,
        settings.dataset,
        identity,
        settings.history_start.isoformat(),
        str(hours),
        end.isoformat() if end else None,
    ]
    return hashlib.sha256(json.dumps(values).encode()).hexdigest()


def _restart_only_changes_bounds(
    saved: Checkpoint, settings: LoopSettings, hours: int
) -> bool:
    # Reconstruct the old scope: its cutoff was either explicit or clock-selected.
    # Matching the entire hash proves target/shop/window size are unchanged.
    previous = replace(settings, history_start=saved.start)
    return saved.scope in {
        _scope(previous, hours, None),
        _scope(previous, hours, saved.end),
    }


@dataclass(frozen=True)
class _Run:
    """One request's fixed scope and the candidate and published pipelines."""

    settings: LoopSettings
    scope: str
    window_hours: int
    restart_candidate: bool
    candidate: Pipeline
    pipe: Pipeline

    def conflicts(self, saved: Checkpoint | None) -> bool:
        """Unfinished work belongs to another scope that a restart cannot adopt."""
        return (
            saved is not None
            and saved.scope != self.scope
            and not (
                self.restart_candidate
                and _restart_only_changes_bounds(
                    saved, self.settings, self.window_hours
                )
            )
            and (
                not saved.published
                or self.candidate.has_pending_data
                or self.pipe.has_pending_data
            )
        )

    def report(
        self, saved: Checkpoint, removed: int, completed_at: datetime
    ) -> LoadReport:
        return LoadReport(
            saved.snapshot_id,
            self.settings.shop_id,
            saved.rows,
            removed,
            saved.windows,
            saved.requests,
            saved.splits,
            saved.end,
            completed_at,
        )


@dataclass(frozen=True)
class _Notifier:
    progress: Progress | None
    total_windows: int
    started: float

    def __call__(self, phase: str, checkpoint: Checkpoint, **extra: object) -> None:
        if self.progress is not None:
            self.progress(
                {
                    "phase": phase,
                    "snapshot_id": checkpoint.snapshot_id,
                    "completed_windows": checkpoint.windows,
                    "total_windows": self.total_windows,
                    "rows": checkpoint.rows,
                    "elapsed_seconds": round(time.monotonic() - self.started, 3),
                    "snapshot_end": checkpoint.end.isoformat(),
                    **extra,
                }
            )


def _check_request(
    settings: LoopSettings, end: datetime | None, window_hours: int
) -> None:
    if type(window_hours) is not int or not 1 <= window_hours <= MAX_WINDOW_HOURS:
        raise GuardError(
            f"Loop window size must be between 1 and {MAX_WINDOW_HOURS} hours"
        )
    if end is not None and (end.tzinfo is None or end <= settings.history_start):
        raise GuardError(
            "Loop snapshot end must be timezone-aware and after history start"
        )


def _adopt_published(
    run: _Run, saved: Checkpoint, candidate_writes: Writes
) -> LoadReport | None:
    """Finish a snapshot that was published before its checkpoint recorded it."""
    result = published_result(run.pipe, saved)
    if result is None:
        return None
    stage_window(candidate_writes, [], replace(saved, published=True))
    coverage.publish(run.pipe, SOURCE, saved.end)
    return run.report(saved, *result)


def _new_checkpoint(settings: LoopSettings, scope: str, upper: datetime) -> Checkpoint:
    if upper.tzinfo is None or upper <= settings.history_start:
        raise GuardError("Loop snapshot needs a positive timezone-aware history range")
    return Checkpoint(
        scope,
        uuid.uuid4().hex,
        settings.history_start,
        upper,
        settings.history_start,
    )


def _check_plan(run: _Run, saved: Checkpoint, planned: list[Window]) -> None:
    if (
        saved.start != run.settings.history_start
        or saved.windows > len(planned)
        or saved.next_start
        != (planned[saved.windows - 1].end if saved.windows else saved.start)
    ):
        raise GuardError("Loop checkpoint does not match its window plan")
    if (
        saved.windows
        and candidate_count(run.candidate, run.settings.shop_id) != saved.rows
    ):
        raise GuardError("Loop candidate count does not match its checkpoint")


def _checked_removals(run: _Run, saved: Checkpoint) -> int:
    removed = removed_count(run.pipe, run.candidate, run.settings.shop_id, saved.rows)
    if removed > run.settings.max_removed_rows:
        raise GuardError(
            f"snapshot would remove {removed} returns; the limit is "
            f"{run.settings.max_removed_rows}. Nothing was published."
        )
    return removed


def _load_snapshot(
    settings: LoopSettings,
    *,
    transport: HttpGet,
    sleep: Callable[[float], None],
    clock: Callable[[], datetime],
    end: datetime | None,
    window_hours: int,
    progress: Progress | None,
    restart_candidate: bool,
) -> LoadReport:
    _check_request(settings, end, window_hours)
    started = time.monotonic()
    run = _Run(
        settings,
        _scope(settings, window_hours, end),
        window_hours,
        restart_candidate,
        pipeline(settings, candidate=True),
        pipeline(settings),
    )
    if run.conflicts(restore(run.candidate)):
        raise GuardError(
            "Loop candidate scope changed; unfinished work was not modified"
        )
    recovering_candidate = run.candidate.has_pending_data
    candidate_writes = open_writes(run.candidate)
    run.candidate.sync_destination()
    saved = restore(run.candidate)
    if run.conflicts(saved):
        raise GuardError("Restored Loop candidate scope does not match this request")
    snapshot_writes = open_writes(run.pipe)
    if (
        saved is not None
        and saved.scope == run.scope
        and not restart_candidate
        and (not saved.published or recovering_candidate)
    ):
        adopted = _adopt_published(run, saved, candidate_writes)
        if adopted is not None:
            return adopted
    if saved is None or saved.published or restart_candidate:
        saved = _new_checkpoint(settings, run.scope, end or clock())
    planned = windows(saved.start, saved.end, hours=window_hours)
    _check_plan(run, saved, planned)
    notify = _Notifier(progress, len(planned), started)
    notify("restarted" if restart_candidate else "resumed", saved)
    client = LoopReturnsClient(
        settings.api_key, settings.shop_id, http_get=transport, sleep=sleep
    )
    client.stats.requests = saved.requests
    client.stats.splits = saved.splits
    for window in planned[saved.windows :]:
        notify(
            "window_started",
            saved,
            start=window.start.isoformat(),
            end=window.end.isoformat(),
        )
        rows = [
            to_row(header) for header in client.fetch_window(window.start, window.end)
        ]
        next_checkpoint = replace(
            saved,
            next_start=window.end,
            windows=saved.windows + 1,
            rows=saved.rows + len(rows),
            requests=client.stats.requests,
            splits=client.stats.splits,
        )
        stage_window(candidate_writes, rows, next_checkpoint, first=saved.windows == 0)
        if candidate_count(run.candidate, settings.shop_id) != next_checkpoint.rows:
            raise GuardError("Loop candidate has conflicting copies across windows")
        saved = next_checkpoint
        notify("window_committed", saved, window_rows=len(rows))

    removed = _checked_removals(run, saved)
    completed_at = clock()
    evidence: dict[str, object] = {
        "snapshot_id": saved.snapshot_id,
        "shop_id": settings.shop_id,
        "row_count": saved.rows,
        "removed_count": removed,
        "window_count": saved.windows,
        "snapshot_end": saved.end,
        "completed_at": completed_at,
    }
    notify("publishing", saved)
    run_snapshot(snapshot_writes, candidate_rows(run.candidate), evidence)
    stage_window(candidate_writes, [], replace(saved, published=True))
    # The snapshot holds every return read up to its end.
    coverage.publish(run.pipe, SOURCE, saved.end)
    notify("published", saved)
    return run.report(saved, removed, completed_at)
