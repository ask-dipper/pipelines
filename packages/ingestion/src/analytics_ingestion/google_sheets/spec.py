"""Which sheet tabs to capture: ``sources.google_sheets.sheets`` in client.yaml.

Each tab is named by its stable numeric ``sheet_id`` (not its title), with the
exact source headers to read and the column name each header loads as. Headers
are matched exactly, so source spelling and trailing spaces are intentional.
client.yaml's reader checks them (``analytics_client_config.SheetTab``).
"""

from collections.abc import Mapping

from analytics_client_config import SheetTab, load

from analytics_ingestion.client import not_listed

SOURCE = "google_sheets"

# One approved tab: where it is, which headers to read, and how to name them.
SheetSpec = SheetTab


def configured_sheets(env: Mapping[str, str]) -> tuple[SheetSpec, ...]:
    """The tabs client.yaml lists, in its order."""
    options = load(env).sources.google_sheets
    if options is None:
        raise ValueError(not_listed(SOURCE, env))
    return options.sheets
