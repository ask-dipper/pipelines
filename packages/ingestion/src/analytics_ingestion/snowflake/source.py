"""Snowflake tables for one window (ADR 0058): a SQL read of each table.

``source(name, connection)`` is the source of one client.yaml connection: the
tables of one schema of a Snowflake database, read with the key pair in the
settings file ``snowflake_<name>.json`` and loaded into ``raw_snowflake_<name>``. A
data share, such as Heap's export, is mounted in the reading account as a
database and read like any other. The source's name is ``snowflake.<name>``,
as client.yaml lists it. It imports no orchestrator and keeps no cursor;
callers use ``kit.windowed.load``.

Each table is read by ``kit.sql``, through dlt's ``sql_database`` and the
``snowflake-sqlalchemy`` driver: a table with a ``window_column`` is
windowed, merged on its primary key and pruned by its ``<table>_keys``
snapshot; any other table is a snapshot, replaced by each read or, with
``keep_history``, kept beside the earlier ones.

Every session runs in UTC, so a window compares the same instants whatever
the account's time zone. Reads run on the connection's warehouse, which
bills while they run; cost is not capped here.
"""

from collections.abc import Mapping
from datetime import datetime

import sqlalchemy as sa
from analytics_client_config import SnowflakeConnection
from cryptography.hazmat.primitives import serialization
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.sql_database.schema_types import TypeEngineAny

from analytics_ingestion.kit import sql, windowed
from analytics_ingestion.kit.runtime import dataset_name, target, target_name
from analytics_ingestion.kit.settings_file import Value, text_value
from analytics_ingestion.snowflake.source_declaration import SETTINGS as SNOWFLAKE

SOURCE = "snowflake"
# Tags each query, so the account's query history shows what read it.
QUERY_TAG = "analytics-ingestion"


def source(
    name: str, connection: SnowflakeConnection, time_zone: str
) -> windowed.WindowedSource:
    """Connection ``name``'s tables, as its client.yaml block lists them; a
    date window column reads days of ``time_zone``, the reporting time zone."""
    relation = f"{connection.database}.{connection.schema}"
    tables = connection.tables

    def pipeline(env: Mapping[str, str]) -> Pipeline:
        # The scope keeps another database or schema from sharing its state.
        return target(env, target_name(f"{SOURCE}.{name}")).source_pipeline(
            dataset_name(f"{SOURCE}.{name}"), scope=relation
        )

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        engine = connect(env, name, connection)
        database = sql.Database(engine, connection.schema, generic_type)
        return sql.read_tables(database, tables, (start, end), time_zone)

    label = f"{SOURCE}.{name}"
    manifest = sql.manifest(label, tables, relation)
    return windowed.WindowedSource(label, manifest, pipeline, read)


def connect(
    env: Mapping[str, str], name: str, connection: SnowflakeConnection
) -> sa.Engine:
    """The engine that reads connection ``name``. Settings and the key fail
    before any query."""
    form = SNOWFLAKE.connection(name)
    return sa.create_engine(
        "snowflake://",
        connect_args=connect_arguments(form.name, form.read(env), connection),
    )


def connect_arguments(
    file: str, values: Mapping[str, Value], connection: SnowflakeConnection
) -> dict[str, object]:
    """What the Snowflake connector signs in and reads with. Errors name
    ``file``, never the key."""
    return {
        "account": text_value(values, "account"),
        "user": text_value(values, "user"),
        "role": text_value(values, "role"),
        "private_key": _private_key(file, values),
        "database": connection.database,
        "schema": connection.schema,
        "warehouse": connection.warehouse,
        "session_parameters": {"TIMEZONE": "UTC", "QUERY_TAG": QUERY_TAG},
    }


def _private_key(file: str, values: Mapping[str, Value]) -> bytes:
    """The PEM key as the unencrypted PKCS#8 DER the connector takes."""
    passphrase = values.get("private_key_passphrase")
    try:
        key = serialization.load_pem_private_key(
            text_value(values, "private_key").strip().encode(),
            password=passphrase.encode() if isinstance(passphrase, str) else None,
        )
    except (ValueError, TypeError):
        raise ValueError(
            f"{file}.json private_key is not a PEM private key its passphrase opens"
        ) from None
    return key.private_bytes(
        serialization.Encoding.DER,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )


def generic_type(sql_type: TypeEngineAny) -> TypeEngineAny:
    """Snowflake's own column types, by the name the driver gives each, as
    generic ones dlt maps. TIMESTAMP_TZ and TIMESTAMP_LTZ are instants;
    TIMESTAMP_NTZ is a wall-clock time. VARIANT, OBJECT, ARRAY and the other
    semi-structured, spatial and vector types arrive as JSON text and load as
    text, as does DECFLOAT, whose 38 significant digits no decimal column
    holds at every scale."""
    name = sql_type.__visit_name__
    if name in ("TIMESTAMP_TZ", "TIMESTAMP_LTZ"):
        return sa.DateTime(timezone=True)
    if name == "TIMESTAMP_NTZ":
        return sa.DateTime()
    if name in _AS_TEXT:
        return sa.Text()
    return sql_type


_AS_TEXT = frozenset(
    {
        "VARIANT",
        "OBJECT",
        "SNOWFLAKE_ARRAY",
        "MAP",
        "GEOGRAPHY",
        "GEOMETRY",
        "VECTOR",
        "DECFLOAT",
    }
)
