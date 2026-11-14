"""Report sources share shopify.json but keep independent targets and state."""

from collections.abc import Mapping
from dataclasses import replace

from analytics_ingestion.kit.runtime import IDENTIFIER
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.reports import ReportKind
from analytics_ingestion.shopify.settings import Settings, settings_from_env


def report_settings_from_env(env: Mapping[str, str], kind: ReportKind) -> Settings:
    source = f"shopify_{kind}"
    variable = f"{source.upper()}_DATASET"
    dataset = env.get(variable, f"{source}_raw")
    if not IDENTIFIER.fullmatch(dataset):
        raise ConfigurationError(f"{variable} must be an identifier")
    return replace(settings_from_env(env, source=source), dataset=dataset)
