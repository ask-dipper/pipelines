"""The client's own pipes that load on their own (ADR 0050).

``pipes`` in client.yaml lists them by name. Listing a pipe gives it a load
job; a ``schedule`` also gives it a schedule at the cadence ``refresh`` names,
no faster than ``PIPE_LANE``, and for a daily or weekly refresh at the time of
day ``at`` names (ADR 0063):

.. code-block:: yaml

    pipes:
      helpdesk:
        schedule:
          refresh: daily
          at: "00:00"

The pipe itself, ``pipes/<name>.yaml`` in the client repository (ADR 0049), is
read when a load runs, never here.
"""

import re
from collections.abc import Collection
from dataclasses import dataclass
from typing import cast

from analytics_client_config.lanes import PIPE_LANE
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Refresh, schedule

# A pipe's name, as its file, its settings file and its dataset carry it.
NAME = re.compile(r"[a-z][a-z0-9_]{0,39}")


@dataclass(frozen=True)
class Pipe:
    """One listed pipe. ``schedule`` is when its schedule runs; None gives it
    no schedule, and its load runs only by hand."""

    schedule: Refresh | None


def parse_pipes(
    reader: Reader,
    taken: Collection[str],
    reserved_prefixes: Collection[str] = (),
) -> dict[str, Pipe]:
    """The listed pipes by name. ``taken`` are the names whose raw dataset or
    settings file a pipe would share (toolkit sources and connectors), and
    ``reserved_prefixes`` are ``<connection_source>_`` / ``<connection_connector>_``
    prefixes reserved for named connections so a pipe can never collide with a
    connection even when the connection is currently off."""
    pipes: dict[str, Pipe] = {}
    for key in reader.values:
        name = cast(str, key)
        if not NAME.fullmatch(name):
            raise reader.error(f"must match {NAME.pattern}", name)
        if name in taken or any(
            name.startswith(prefix) for prefix in reserved_prefixes
        ):
            raise reader.error(
                "must not reuse the name of a source or a connection", name
            )
        pipe = reader.child(name)
        pipe.only("schedule")
        if not pipe.has("schedule"):
            pipes[name] = Pipe(None)
            continue
        pipes[name] = Pipe(schedule(pipe.child("schedule"), PIPE_LANE))
    return pipes
