"""Snowflake connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig
from analytics_client_config.sources import snowflake as snowflake_config

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.sql import dataset_name as sql_dataset
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import SourceDeclaration

# One file per connection: snowflake_<connection>.json. Snowflake requires key
# pairs, not passwords, for service users.
SETTINGS = SettingsFile(
    "snowflake_<connection>",
    ("{account}.snowflakecomputing.com",),
    (
        Field(
            "account",
            "Account identifier",
            "The account that holds the database or share, such as myorg-myaccount.",
            secret=False,
            pattern=r"[A-Za-z0-9][A-Za-z0-9_.-]*",
            rule="an account identifier such as myorg-myaccount, not a URL",
        ),
        Field("user", "User", "The service user that reads.", secret=False),
        Field(
            "role",
            "Role",
            "The role that may read the tables and use the warehouse.",
            secret=False,
        ),
        Field(
            "private_key",
            "Private key",
            "The user's private key in PEM, from -----BEGIN to -----END.",
            pattern=r"(?s)\s*-----BEGIN [A-Z ]*PRIVATE KEY-----.+"
            r"-----END [A-Z ]*PRIVATE KEY-----\s*",
            rule="a PEM private key",
        ),
        Field(
            "private_key_passphrase",
            "Private key passphrase",
            "The passphrase of an encrypted private key; leave it out otherwise.",
            required=False,
        ),
    ),
)


def _loader(
    config: ClientConfig, _env: Mapping[str, str], connection: str | None
) -> WindowedSource:
    from analytics_ingestion.snowflake.source import source

    assert connection is not None
    return source(
        connection, config.sources.connections_of(snowflake_config.SOURCE)[connection]
    )


def _dataset(_env: Mapping[str, str], connection: str | None) -> str:
    assert connection is not None
    return sql_dataset(connection)


SOURCE = SourceDeclaration(
    name="snowflake",
    connector="snowflake",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=None,
    dataset=_dataset,
    lists_tables=True,
)
