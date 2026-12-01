"""The shape of each source's block in client.yaml, as JSON Schema (ADR 0049).

Derived from the source declarations in ``analytics_client_config.sources``
(ADR 0070).
"""

from analytics_client_config.schema import Schema
from analytics_client_config.sources import DEFAULT_REGISTRY

HISTORY_TRIM_SOURCES = DEFAULT_REGISTRY.history_trim_sources
# Each source's block, and a pipe's, keyed by its path in client.yaml.
BLOCKS: dict[str, Schema] = DEFAULT_REGISTRY.blocks
