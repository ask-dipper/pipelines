"""How often each source's scheduled load can run (ADR 0040).

A client names a cadence in ``schedule.refresh``. Each source has a lane, the
fastest cadence its load can run at for most brands; a client may name that
cadence or any slower one.
"""

from collections.abc import Mapping
from typing import Literal

# What a client may ask for in ``schedule.refresh``, fastest first (ADR 0040).
Cadence = Literal[
    "every_5_minutes",
    "every_15_minutes",
    "every_30_minutes",
    "hourly",
    "daily",
    "weekly",
]
CADENCES: tuple[Cadence, ...] = (
    "every_5_minutes",
    "every_15_minutes",
    "every_30_minutes",
    "hourly",
    "daily",
    "weekly",
)
# How often a source's scheduled load can run for most brands. A lane is a
# floor: a client may name its fastest cadence or any slower one.
Lane = Literal["sub_hourly", "quarter_hourly", "hourly", "daily", "weekly"]
FASTEST: Mapping[Lane, Cadence] = {
    "sub_hourly": "every_5_minutes",
    "quarter_hourly": "every_15_minutes",
    "hourly": "hourly",
    "daily": "daily",
    "weekly": "weekly",
}
# The lane of every pipe a client owns (ADR 0050). The toolkit knows neither
# what a run of one costs nor its tool's limits, so no pipe runs more often
# than hourly.
PIPE_LANE: Lane = "hourly"


def in_lane(lane: Lane) -> tuple[Cadence, ...]:
    """The cadences ``lane`` allows, fastest first."""
    return CADENCES[CADENCES.index(FASTEST[lane]) :]


def allowed(source: str) -> tuple[Cadence, ...]:
    """The cadences a client may name for ``source``, fastest first: its
    lane's fastest cadence and every slower one."""
    from analytics_client_config.sources import DEFAULT_REGISTRY

    return in_lane(DEFAULT_REGISTRY.lanes[source])
