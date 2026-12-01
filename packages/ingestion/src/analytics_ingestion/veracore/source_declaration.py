"""VeraCore connector declaration for ingestion."""

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import Declared, SourceDeclaration

# One file per connection: veracore_<connection>.json, one VeraCore system.
SETTINGS = SettingsFile(
    "veracore_<connection>",
    ("{host}",),
    (
        Field(
            "host",
            "VeraCore host",
            "The VeraCore system's host name, such as rhu123.veracore.com.",
            secret=False,
            pattern=r"[a-z0-9][a-z0-9-]*\.veracore\.com",
            rule="<system>.veracore.com",
        ),
        Field(
            "username",
            "Web service user",
            "A VeraCore web service user, from PMA Web Service User Setup.",
            secret=False,
        ),
        Field("password", "Password", "The web service user's password."),
        Field(
            "system_id",
            "OMS system ID",
            "The six-character ID of the OMS the user signs in to.",
            secret=False,
            pattern=r"[A-Za-z0-9]{6}",
            rule="a six-character system ID",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.veracore import tables as veracore_tables

    return {
        **{name: table.columns() for name, table in veracore_tables.TABLES.items()},
        **{
            f"{name}__{child}": columns(fields)
            for name, table in veracore_tables.TABLES.items()
            for child, fields in table.nested.items()
        },
    }


SOURCE = SourceDeclaration(
    name="veracore",
    connector="veracore",
    settings=SETTINGS,
    declared_columns=_declared,
    shared_staging=True,
)
