"""Loop Returns settings: the API key.

The shop and history start come from client.yaml; the API key is in
loop_returns.json in the source settings folder.
"""

from __future__ import annotations

from collections.abc import Mapping

from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.loop_returns.source_declaration import SETTINGS as LOOP_RETURNS

SOURCE = "loop_returns"


def api_key(env: Mapping[str, str]) -> str:
    return text_value(LOOP_RETURNS.read(env), "api_key")
