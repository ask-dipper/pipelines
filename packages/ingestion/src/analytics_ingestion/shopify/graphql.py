"""Admin GraphQL selections shared by the Shopify sources.

A root page carries the first page of each nested connection (``Nested``); a
follow query reads the rest by parent ID (``follow_query``). Each source's
query version hashes its documents, so a change here changes the version of
every source that selects it.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field

from analytics_ingestion.shopify.client import ShopifyClient
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import next_cursor
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    objects,
    required_str,
)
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
    # The GraphQL type of its nodes, as in their global IDs, when they have
    # connections of their own (``nested``).
    kind: str = ""

    def __post_init__(self) -> None:
        if self.nested and not self.kind:
            raise ValueError("A connection with nested connections names its kind")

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


def node_query(kind: str, selection: str) -> str:
    """A document reading ``selection`` of the ``kind`` node ``$id``, after
    ``$after``: the shape ``follow`` reads."""
    return (
        f"query($id: ID!, $after: String) {{ node(id: $id) {{ id ... on {kind} "
        f"{{ {selection} }} }} }}"
    )


def follow_query(kind: str, name: str, connection: Nested) -> str:
    """The rest of a ``kind`` node's ``name`` connection."""
    return node_query(kind, connection.select(name, follow=True))


def rest(
    owner: JsonObject, name: str, fetch: Callable[[str], JsonObject | None]
) -> list[JsonObject] | None:
    """Every node of ``owner``'s ``name`` connection: the page that came with
    it, then each following page. ``fetch`` returns the owner as read after a
    cursor, or None if it vanished, and then so does this."""
    page = as_object(owner.get(name), name)
    nodes = objects(page.get("nodes"), name)
    cursors: set[str] = set()
    while (cursor := next_cursor(page, cursors, name)) is not None:
        found = fetch(cursor)
        if found is None:
            return None
        page = as_object(found.get(name), name)
        nodes.extend(objects(page.get("nodes"), name))
    return nodes


def follow(
    client: ShopifyClient,
    parent_id: str,
    name: str,
    parent: JsonObject,
    document: str,
    path: str,
    under: Sequence[str] = (),
) -> list[JsonObject] | None:
    """Every node of ``parent``'s ``name`` connection, or None if the parent
    vanished. ``document`` takes ``$id`` and ``$after`` and selects the
    connection under ``node(id: $id)``, inside the objects named by
    ``under``; ``parent`` is the innermost of those objects."""

    def fetch(cursor: str) -> JsonObject | None:
        data = client.query(document, {"id": parent_id, "after": cursor}, path=path)
        if data.get("node") is None:
            return None
        found = as_object(data.get("node"), path)
        if found.get("id") != parent_id:
            raise SourceError(f"{name} page returned another identity")
        for key in under:
            found = as_object(found.get(key), key)
        return found

    return rest(parent, name, fetch)


def complete(
    client: ShopifyClient, node: JsonObject, kind: str, nested: Mapping[str, Nested]
) -> JsonObject | None:
    """``node``, of GraphQL type ``kind``, with each connection in ``nested``
    replaced by all of its nodes, each of them complete in turn; None if it or
    a node under it was deleted during the read."""
    node_id = required_str(node, "id")
    whole = dict(node)
    for name, connection in nested.items():
        document = follow_query(kind, name, connection)
        found = follow(client, node_id, name, node, document, f"{kind}:{name}")
        if found is None:
            return None
        if connection.nested:
            children: list[JsonObject] = []
            for child in found:
                full = complete(client, child, connection.kind, connection.nested)
                if full is None:
                    return None
                children.append(full)
            found = children
        whole[name] = found
    return whole
