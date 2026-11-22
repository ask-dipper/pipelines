"""Explicit runtime configuration, parsed before any API call or write.

The destination is the shared kit target: local loads DuckDB; development and
production write the client's warehouse only when every value it needs is set.
No value falls back to a production target.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime

from analytics_client_config import LoopReturns

from analytics_ingestion.kit.runtime import (
    IDENTIFIER,
    Target,
    target,
)
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.loop_returns.errors import ConfigurationError
from analytics_ingestion.settings_forms import LOOP_RETURNS

SOURCE = "loop_returns"
DEFAULT_DATASET = "LOOP_RETURN_HEADERS_RAW"


@dataclass(frozen=True)
class LoopSettings:
    api_key: str = field(repr=False)
    shop_id: str
    dataset: str
    history_start: datetime
    max_removed_rows: int
    target: Target

    @property
    def environment(self) -> str:
        return self.target.environment


def dataset_name(env: Mapping[str, str]) -> str:
    """The dataset setting: ``LOOP_RETURN_HEADERS_RAW``, or what
    ``LOOP_RETURNS_DATASET`` names. The load writes it in lowercase."""
    dataset = env.get("LOOP_RETURNS_DATASET", DEFAULT_DATASET)
    if not IDENTIFIER.fullmatch(dataset):
        raise ConfigurationError("LOOP_RETURNS_DATASET must be an identifier")
    return dataset


def settings_from_env(env: Mapping[str, str], source: LoopReturns) -> LoopSettings:
    """Fail on missing or inconsistent configuration; never fall back to production.

    ``source`` holds the client.yaml options: shop, history start and the
    removal allowance. The environment selects the target; the API key is in
    loop_returns.json in the source settings folder.
    """
    try:
        selected = target(env, SOURCE)
        api_key = text_value(LOOP_RETURNS.read(env), "api_key")
    except ValueError as error:
        raise ConfigurationError(str(error)) from None
    dataset = dataset_name(env)
    return LoopSettings(
        api_key=api_key,
        shop_id=source.shop_id,
        dataset=dataset,
        history_start=source.history_start,
        max_removed_rows=source.max_removed_rows,
        target=selected,
    )
