from pathlib import Path

from dagster import Definitions, definitions, load_from_defs_folder

from analytics_ingestion.kit.calendar_ticks import check_dependencies


@definitions
def defs() -> Definitions:
    loaded = load_from_defs_folder(path_within_project=Path(__file__).parent)
    check_dependencies(loaded)
    return loaded
