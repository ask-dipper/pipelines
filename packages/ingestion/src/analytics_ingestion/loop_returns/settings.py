"""Loop Returns settings: the dataset name and the API key.

The shop and history start come from client.yaml; the API key is in
loop_returns.json in the source settings folder.
"""

from __future__ import annotations

from collections.abc import Mapping

from analytics_ingestion.kit.runtime import IDENTIFIER
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.loop_returns.source_declaration import SETTINGS as LOOP_RETURNS

SOURCE = "loop_returns"
DEFAULT_DATASET = "LOOP_RETURN_HEADERS_RAW"


def dataset_name(env: Mapping[str, str]) -> str:
    """The dataset setting: ``LOOP_RETURN_HEADERS_RAW``, or what
    ``LOOP_RETURNS_DATASET`` names. The load writes it in lowercase."""
    dataset = env.get("LOOP_RETURNS_DATASET", DEFAULT_DATASET)
    if not IDENTIFIER.fullmatch(dataset):
        raise ValueError("LOOP_RETURNS_DATASET must be an identifier")
    return dataset


def api_key(env: Mapping[str, str]) -> str:
    return text_value(LOOP_RETURNS.read(env), "api_key")
