"""Admin GraphQL selections shared by the Shopify sources.

A root page carries the first page of each nested connection (``Nested``); a
follow query reads the rest by parent ID (``follow_query``). Each source's
query version hashes its documents, so a change here changes the version of
every source that selects it.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from analytics_ingestion.shopify.queries import PAGE_INFO

MONEY_V2 = "{ amount currencyCode }"
METAFIELD_FIELDS = "id namespace key type value createdAt updatedAt"


@dataclass(frozen=True)
class Nested:
    """A connection under a parent: its fields, the nodes of the page that
    comes with the parent and of each follow page, and its own connections."""

    fields: str
    first: int
    more: int
    arguments: str = ""
    nested: Mapping[str, Nested] = field(default_factory=dict[str, "Nested"])

    def select(self, name: str, follow: bool = False) -> str:
        """The connection as a selection: the first page, or a follow page
        after ``$after``."""
        size = (
            f"first: {self.more}, after: $after" if follow else f"first: {self.first}"
        )
        arguments = f"{size}, {self.arguments}" if self.arguments else size
        fields = " ".join(
            [self.fields, *(child.select(key) for key, child in self.nested.items())]
        )
        return f"{name}({arguments}) {{ nodes {{ {fields} }} {PAGE_INFO} }}"


def follow_query(kind: str, name: str, connection: Nested) -> str:
    """The rest of a ``kind`` node's ``name`` connection."""
    return (
        f"query($id: ID!, $after: String) {{ node(id: $id) {{ id ... on {kind} "
        f"{{ {connection.select(name, follow=True)} }} }} }}"
    )
