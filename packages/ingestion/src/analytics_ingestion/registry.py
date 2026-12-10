"""Per-connector source declarations for ingestion (ADR 0070).

Each connector package under ``analytics_ingestion`` declares its sources in
``<connector>/source_declaration.py``. Shared registries (settings forms,
declared/inferred columns, shared staging, history trim) derive from these
declarations so adding a connector edits only its own folder.
"""

import importlib
import importlib.util
import pkgutil
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from functools import cache
from typing import cast

from analytics_client_config import ClientConfig
from dlt.common.schema.typing import TColumnSchema, TTableSchemaColumns

import analytics_ingestion
from analytics_ingestion.kit.history_trim import HistoryTrim
from analytics_ingestion.kit.reads import Reads
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource

Declared = Mapping[str, TTableSchemaColumns]

DIGITS_PATTERN = r"[0-9]+"
GOOGLE_TOKEN_HOST = "oauth2.googleapis.com"


def google_service_account(what: str) -> Field:
    return Field(
        "service_account",
        "Service account key",
        f"The JSON key of a Google service account that may read {what}.",
        kind="json",
    )


def named_columns(hints: Sequence[TColumnSchema]) -> TTableSchemaColumns:
    found: TTableSchemaColumns = {}
    for hint in hints:
        name = hint.get("name")
        if name is None:
            raise ValueError("A declared column has no name")
        found[name] = hint
    return found


Loader = Callable[[ClientConfig, Mapping[str, str], str | None], WindowedSource]


@dataclass(frozen=True)
class SourceDeclaration:
    """Orchestrator-agnostic metadata and loader factory for one ingestion source."""

    name: str
    connector: str
    settings: SettingsFile
    loader: Loader
    declared_columns: Callable[[], Declared] | None = None
    shared_staging: bool = False
    # The source's rows before a history trim's cutoff (ADR 0065), for a
    # source whose client.yaml block takes ``retain_from``.
    history_trim: Callable[[], HistoryTrim] | None = None
    rerun_days: int = 1
    days_per_run: int = 7
    max_runtime: timedelta | None = None
    incremental: bool = False
    # Which scheduled run reads each table the refresh does not, or not
    # only: the daily or the weekly audit (ADR 0089).
    reads: tuple[Reads, ...] = ()
    api_budget: str | None = None
    lists_tables: bool = False
    job_per_table: bool = False
    # What the windowed rows are, named in schedule descriptions.
    rows: str | None = None


@dataclass(frozen=True)
class IngestionRegistry:
    """Derived ingestion metadata built from an explicit iterable of declarations."""

    declarations: Mapping[str, SourceDeclaration]
    forms: dict[str, SettingsFile]
    declared: Mapping[str, Declared]
    inferred: frozenset[str]
    shared_staging: frozenset[str]

    @classmethod
    def from_declarations(
        cls, items: Iterable[SourceDeclaration]
    ) -> "IngestionRegistry":
        ordered = sorted(items, key=lambda item: item.name)
        declarations: dict[str, SourceDeclaration] = {}
        forms: dict[str, SettingsFile] = {}
        declared: dict[str, Declared] = {}
        inferred: set[str] = set()
        shared_staging: set[str] = set()
        for item in ordered:
            if item.name in declarations:
                raise ValueError(f"Duplicate ingestion source declaration: {item.name}")
            declarations[item.name] = item
            existing = forms.get(item.settings.name)
            if existing is not None and existing != item.settings:
                raise ValueError(
                    f"Conflicting settings form for {item.settings.name!r}"
                )
            forms[item.settings.name] = item.settings
            if item.declared_columns is None:
                inferred.add(item.name)
            else:
                declared[item.name] = item.declared_columns()
            if item.shared_staging:
                shared_staging.add(item.name)
        return cls(
            declarations=declarations,
            forms=dict(sorted(forms.items())),
            declared=declared,
            inferred=frozenset(inferred),
            shared_staging=frozenset(shared_staging),
        )


def discover() -> tuple[SourceDeclaration, ...]:
    """Discover ``<connector>.source_declaration`` modules without importing
    non-connector packages (such as ``defs`` or ``kit``)."""
    found: list[SourceDeclaration] = []
    for info in sorted(
        pkgutil.iter_modules(analytics_ingestion.__path__), key=lambda item: item.name
    ):
        if not info.ispkg:
            continue
        module_name = f"analytics_ingestion.{info.name}.source_declaration"
        if importlib.util.find_spec(module_name) is None:
            continue
        module = importlib.import_module(module_name)
        if hasattr(module, "SOURCES"):
            found.extend(cast(Iterable[SourceDeclaration], module.SOURCES))
        elif hasattr(module, "SOURCE"):
            found.append(cast(SourceDeclaration, module.SOURCE))
        else:
            raise ValueError(f"{module_name}: expected SOURCE or SOURCES declaration")
    return tuple(found)


@cache
def default_registry() -> IngestionRegistry:
    """Cached registry discovered from connector packages."""
    return IngestionRegistry.from_declarations(discover())
