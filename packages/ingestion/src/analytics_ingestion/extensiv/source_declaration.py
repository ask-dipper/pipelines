"""Extensiv connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig
from analytics_client_config.sources import extensiv as extensiv_config

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import Declared, SourceDeclaration

# One file per connection: extensiv_<connection>.json, one warehouse account.
SETTINGS = SettingsFile(
    "extensiv_<connection>",
    ("secure-wms.com",),
    (
        Field(
            "client_id",
            "Client ID",
            "The REST API client ID (a GUID) the warehouse gave for this account.",
            secret=False,
            pattern=r"[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-"
            r"[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}",
            rule="a GUID, such as 1a2b3c4d-0000-1111-2222-333344445555",
        ),
        Field(
            "client_secret",
            "Client secret",
            "The REST API client secret that goes with the client ID.",
            pattern=r"[^\s\"']+",
            rule="the secret without spaces or quotes",
        ),
        Field(
            "user_login_id",
            "User login ID",
            "The number of the warehouse user the API acts as.",
            secret=False,
            pattern=r"[1-9][0-9]*",
            rule="a whole number",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.extensiv.tables import SPECS

    return {
        **{spec.name: spec.columns() for spec in SPECS},
        **{
            f"{spec.name}__{child}": columns(fields)
            for spec in SPECS
            for child, fields in spec.nested.items()
        },
    }


def _loader(
    config: ClientConfig, _env: Mapping[str, str], connection: str | None
) -> WindowedSource:
    from analytics_ingestion.extensiv.source import source

    assert connection is not None
    return source(
        connection, config.sources.connections_of(extensiv_config.SOURCE)[connection]
    )


SOURCE = SourceDeclaration(
    name="extensiv",
    connector="extensiv",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    shared_staging=True,
    rows="Extensiv orders and receipts",
)
