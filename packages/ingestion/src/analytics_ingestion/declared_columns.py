"""Each source's statically declared raw tables and columns.

Derived from each connector's ``source_declaration.py`` (ADR 0070).
Keys are client.yaml source names; each maps the tables its loads write,
by dlt's normalized table name, to their dlt column hints. A source whose
columns dlt infers from the data it reads is in ``INFERRED`` instead.
"""

from collections.abc import Mapping

from analytics_ingestion.registry import Declared, default_registry

# Sources whose raw columns come from the data each load reads.
INFERRED: frozenset[str] = default_registry().inferred
DECLARED: Mapping[str, Declared] = default_registry().declared


def declared(source: str) -> Declared | None:
    """The columns ``source`` declares, as client.yaml lists it: a named
    connection declares its source's columns (ADR 0067). None for a source
    whose loads infer its columns."""
    return DECLARED.get(source.partition(".")[0])
