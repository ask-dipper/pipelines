"""Column declarations shared by the Shopify raw contracts.

Each source's model module declares its own tables with these builders. The
column groups here hold the wording every source shares; a source passes the
words that differ, such as the record name or what its evidence rows count.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from analytics_ingestion.shopify.pipeline import Column

# Physical raw table name -> its columns. Each model module exports one
# ``TABLES`` mapping covering every table its source writes.
Tables = dict[str, Sequence[Column]]


def nested(root: str, tables: Mapping[tuple[str, ...], Sequence[Column]]) -> Tables:
    """Physical names of the child tables dlt nests under ``root``."""
    return {"__".join((root, *path)): columns for path, columns in tables.items()}


def text(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "text", nullable, description=description)


def timestamp(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "timestamp", nullable, description=description)


def boolean(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "bool", nullable, description=description)


def integer(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "bigint", nullable, description=description)


def decimal(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "decimal", nullable, description=description)


SHOP_ID = text("shop_id", "Shopify global ID of the shop the row was read from.", False)
BATCH_ID = text("batch_id", "Dagster run ID of the ingestion run.", False)
POSITION = integer(
    "position", "Zero-based position in the source list; not a durable ID.", False
)
QUERY_VERSION_DESCRIPTION = "Fingerprint of the GraphQL query documents used."


def provenance(record: str, kinds: str = "refresh, reextract or sweep") -> list[Column]:
    """The run that read a ``record`` and how it chose the record."""
    return [
        text("_batch_id", "Dagster run ID of the run that loaded the row.", False),
        timestamp("_observed_at", f"UTC instant ingestion read the {record}.", False),
        text(
            "_extraction_kind",
            f"How the run selected the {record}: {kinds}.",
            False,
        ),
    ]


def content_hash(record: str) -> Column:
    return text(
        "content_hash",
        f"SHA-256 of the {record}'s parsed fields and children, without "
        "updated_at fields.",
        False,
    )


def source_metadata(record: str) -> list[Column]:
    """The query, parser and API version that produced a ``record``."""
    return [
        text("_query_version", QUERY_VERSION_DESCRIPTION, False),
        integer(
            "_extraction_revision",
            f"Raw contract revision that parsed the {record}.",
            False,
        ),
        text(
            "_api_version",
            f"Shopify Admin API version that served the {record}.",
            False,
        ),
    ]


def version_metadata(
    record: str, kinds: str = "refresh, reextract or sweep"
) -> list[Column]:
    """Metadata of a record table of a source that keeps versions."""
    return [*provenance(record, kinds), content_hash(record), *source_metadata(record)]


def seen_columns(
    key: Column,
    record: str,
    updated_at: str,
    kinds: str = "refresh, reextract or sweep",
) -> list[Column]:
    """One row per record: the hash of the content last read and when
    (``load_cycle``). ``updated_at`` describes that column."""
    return [
        SHOP_ID,
        key,
        timestamp("updated_at", updated_at, False),
        *provenance(record, kinds),
        content_hash(record),
    ]


def reject_columns(
    key: Column, updated_at: str, *, subject: str = "version"
) -> list[Column]:
    """A reject: the ``subject`` that failed the contract and why.
    ``updated_at`` describes that column."""
    return [
        SHOP_ID,
        key,
        timestamp("updated_at", updated_at, False),
        text(
            "run_id", f"Dagster run ID of the run that rejected the {subject}.", False
        ),
        text("error", f"Why the {subject} failed the field contract.", False),
        timestamp("rejected_at", "UTC instant the run recorded the reject.", False),
    ]


def metafield_columns(owner: str) -> list[Column]:
    """A metafield of an ``owner``, without the owner's keys."""
    return [
        text("metafield_id", "Shopify global ID of the metafield.", False),
        text("namespace", "Metafield namespace.", False),
        text("key", "Metafield key within its namespace.", False),
        text("type", "Metafield value type, such as single_line_text_field.", False),
        text("value", f"Value of the {owner} metafield as Shopify serializes it."),
        timestamp("created_at", "UTC instant the metafield was created."),
        timestamp("updated_at", "UTC instant the metafield last changed."),
    ]


def evidence_columns(
    entities: str,
    *,
    kinds: str = "refresh, reextract or sweep",
    window_start: str = "Inclusive UTC start of the covered updated_at window.",
    window_end: str = "Exclusive UTC end of the covered updated_at window.",
    completeness: str = (
        "complete, or partial when records changed during the read and were "
        "skipped, or records are still rejected."
    ),
    records_observed: str = "Complete records the run read.",
    versions_loaded: str = "Records whose content had changed, loaded as versions.",
    rejects: str = "Records still rejected after the run, including older rejects.",
) -> list[Column]:
    """One evidence row per entity per run (``load_cycle.evidence_row``).
    ``entities`` lists what ``entity`` holds; the other arguments describe
    the columns whose meaning differs by source."""
    return [
        SHOP_ID,
        BATCH_ID,
        text("entity", f"What the row covers: {entities}.", False),
        text("kind", f"Run kind: {kinds}.", False),
        timestamp("window_start", window_start, False),
        timestamp("window_end", window_end, False),
        text("completeness", completeness, False),
        boolean(
            "is_full_sweep", "Whether the run read every record of the entity.", False
        ),
        timestamp("observed_started_at", "UTC instant extraction started."),
        timestamp("observed_finished_at", "UTC instant extraction finished."),
        timestamp(
            "completed_at", "UTC instant the run recorded this evidence after its load."
        ),
        integer("records_observed", records_observed),
        integer("versions_loaded", versions_loaded),
        integer("rejects", rejects),
        integer("pages", "Source pages the run read."),
        text("load_ids", "Comma-separated dlt load IDs the run committed."),
        text("api_version", "Shopify Admin API version the run used.", False),
        text("query_version", QUERY_VERSION_DESCRIPTION, False),
        integer("extraction_revision", "Raw contract revision of the run's parser."),
    ]
