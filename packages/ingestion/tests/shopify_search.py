"""How the fake shop matches an order search's timestamp terms."""

import re

from analytics_ingestion.shopify.jsonvalue import JsonObject

KEYS = {"updated_at": "updatedAt", "created_at": "createdAt"}
TERM = re.compile(r'(updated_at|created_at):(>=|<)"([^"]+)"')
# A trim's ID listing: orders processed or created on or after its cutoff.
PLACED = re.compile(r'\(processed_at:>="([^"]+)" OR created_at:>="\1"\)')


def matches(data: JsonObject, search: str) -> bool:
    """Whether the order meets every term of the search."""
    if (placed := PLACED.search(search)) is not None:
        floor = placed.group(1)
        processed = str(data.get("processedAt") or "")
        if processed < floor and str(data["createdAt"]) < floor:
            return False
        search = PLACED.sub("", search)
    terms = (
        (str(term.group(1)), str(term.group(2)), str(term.group(3)))
        for term in TERM.finditer(search)
    )
    return all(
        str(data[KEYS[name]]) >= value
        if operator == ">="
        else str(data[KEYS[name]]) < value
        for name, operator, value in terms
    )
