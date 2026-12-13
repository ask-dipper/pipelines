"""Raw asset paths shared by load definitions and jobs that act on their history.

Keep these independent of loaded definitions. A source or table can be
dropped only after its load has disappeared from the client configuration.
"""


def source_prefix(source: str) -> tuple[str, ...]:
    """A source's tables share a prefix, with a segment per named connection."""
    return ("raw", *source.split("."))


def table_path(source: str, table: str) -> tuple[str, ...]:
    return (*source_prefix(source), table)


def pipe_path(pipe: str) -> tuple[str, ...]:
    """A pipe owns exactly one asset, even when a connector shares its name."""
    return ("raw", pipe, f"pipe_{pipe}_raw")
