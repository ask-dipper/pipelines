"""Exact Admin GraphQL documents for the raw discount source.

``discountNodes`` lists code and automatic discounts, whole for a window or
by ID alone for every discount; ``codeDiscountNodes`` lists code discounts
with their newest redeem codes. Every listing is sorted by creation time and
follows its ``$after`` cursor, restarting from the last second read
(``created_at:>=``, ``extract.listing``). The rest of a discount's codes are
sorted by ID, each page its own search after the last ID read (``id:>N`` going
up, ``id:<N`` going down). So no read relies on a cursor past Shopify's
25,000-node limit. A listed ID names a
``DiscountCodeNode`` or a ``DiscountAutomaticNode``; the item-list follow-ups
select both, aliasing each one's discount as ``discount``.

Usage counts (``asyncUsageCount``, ``codesCount``, ``totalSales``),
``status`` (it follows ``startsAt`` and ``endsAt``), ``summary``,
``shortSummary``, ``hasTimelineComment``, ``errorHistory``, ``rollouts``,
``events`` and ``shareableUrls`` are left out: Shopify changes them without
an edit.

Fields of the same name must have the same type in every union member, so
the code discounts' nullable ``recurringCycleLimit`` is aliased
``codeRecurringCycleLimit``. Page sizes keep every document under Shopify's
1,000-point limit for one query.
"""

from __future__ import annotations

from collections.abc import Sequence

from analytics_ingestion.shopify.graphql import (
    METAFIELD_FIELDS,
    MONEY_V2,
    Nested,
    follow_query,
)
from analytics_ingestion.shopify.queries import PAGE_INFO

DISCOUNT_PAGE_SIZE = 40
ID_PAGE_SIZE = 250
CODE_DISCOUNT_PAGE_SIZE = 100
# The first page of each product, variant or collection list of a discount,
# and of the rest read by discount ID.
ITEM_FIRST = 5
ITEM_MORE = 250
# Codes listed with their discount, newest first, and per read of the rest.
CODE_FIRST = 10
CODE_PAGE_SIZE = 250
METAFIELDS = Nested(METAFIELD_FIELDS, 10, 100)

CODE_TYPES = (
    "DiscountCodeBasic",
    "DiscountCodeBxgy",
    "DiscountCodeFreeShipping",
    "DiscountCodeApp",
)
AUTOMATIC_TYPES = (
    "DiscountAutomaticBasic",
    "DiscountAutomaticBxgy",
    "DiscountAutomaticFreeShipping",
    "DiscountAutomaticApp",
)
# Each node type, the field that holds its discount, and that union's members.
NODE_TYPES = {
    "DiscountCodeNode": ("codeDiscount", CODE_TYPES),
    "DiscountAutomaticNode": ("automaticDiscount", AUTOMATIC_TYPES),
}
# What a customer gets, and what they must buy first, by the types with it.
SIDES = {
    "customerGets": (
        "DiscountCodeBasic",
        "DiscountCodeBxgy",
        "DiscountAutomaticBasic",
        "DiscountAutomaticBxgy",
    ),
    "customerBuys": ("DiscountCodeBxgy", "DiscountAutomaticBxgy"),
}
# Each item list and the DiscountItems member that holds it.
ITEM_LISTS = {
    "products": "DiscountProducts",
    "productVariants": "DiscountProducts",
    "collections": "DiscountCollections",
}

_ID_PAGE = f"{{ nodes {{ id }} {PAGE_INFO} }}"


def _items() -> str:
    members = {
        member: " ".join(
            f"{name}(first: {ITEM_FIRST}) {_ID_PAGE}"
            for name, owner in ITEM_LISTS.items()
            if owner == member
        )
        for member in dict.fromkeys(ITEM_LISTS.values())
    }
    return (
        "items { __typename "
        + " ".join(
            f"... on {member} {{ {names} }}" for member, names in members.items()
        )
        + " }"
    )


_PERCENT_OR_AMOUNT = (
    "__typename ... on DiscountPercentage { percentage } "
    f"... on DiscountAmount {{ amount {MONEY_V2} appliesOnEachItem }}"
)
_GETS = (
    f"customerGets {{ appliesOnOneTimePurchase appliesOnSubscription {_items()} "
    f"value {{ {_PERCENT_OR_AMOUNT} ... on DiscountOnQuantity {{ "
    f"quantity {{ quantity }} effect {{ {_PERCENT_OR_AMOUNT} }} }} }} }}"
)
_BUYS = (
    f"customerBuys {{ isOneTimePurchase isSubscription {_items()} "
    "value { __typename ... on DiscountQuantity { quantity } "
    "... on DiscountPurchaseAmount { amount } } }"
)
_MINIMUM = (
    "minimumRequirement { __typename "
    "... on DiscountMinimumQuantity { greaterThanOrEqualToQuantity } "
    f"... on DiscountMinimumSubtotal {{ greaterThanOrEqualToSubtotal {MONEY_V2} }} }}"
)
_SHIPPING = (
    f"maximumShippingPrice {MONEY_V2} destinationSelection {{ __typename "
    "... on DiscountCountries { countries includeRestOfWorld } "
    "... on DiscountCountryAll { allCountries } }"
)
_APP = "appDiscountType { app { id title } appKey functionId title description }"
_COMMON = (
    "title createdAt updatedAt startsAt endsAt tags discountClasses "
    "combinesWith { orderDiscounts productDiscounts shippingDiscounts } "
    "context { __typename ... on DiscountBuyerSelectionAll { all } "
    "... on DiscountCustomers { customers { id } } "
    "... on DiscountCustomerSegments { segments { id } } }"
)
_CODE = "appliesOncePerCustomer usageLimit codeRecurringCycleLimit: recurringCycleLimit"
_APPLIES_ON = "appliesOnOneTimePurchase appliesOnSubscription"
# Each discount type's fields beyond ``_COMMON``.
TYPE_FIELDS = {
    "DiscountCodeBasic": f"{_CODE} {_GETS} {_MINIMUM}",
    "DiscountCodeBxgy": (
        f"appliesOncePerCustomer usageLimit usesPerOrderLimit {_GETS} {_BUYS}"
    ),
    "DiscountCodeFreeShipping": f"{_CODE} {_APPLIES_ON} {_MINIMUM} {_SHIPPING}",
    "DiscountCodeApp": f"{_CODE} {_APPLIES_ON} {_APP}",
    "DiscountAutomaticBasic": f"recurringCycleLimit {_GETS} {_MINIMUM}",
    "DiscountAutomaticBxgy": f"usesPerOrderLimit {_GETS} {_BUYS}",
    "DiscountAutomaticFreeShipping": (
        f"recurringCycleLimit {_APPLIES_ON} {_MINIMUM} {_SHIPPING}"
    ),
    "DiscountAutomaticApp": f"recurringCycleLimit {_APPLIES_ON} {_APP}",
}


def _members(kinds: Sequence[str], fields: dict[str, str]) -> str:
    return " ".join(f"... on {kind} {{ {fields[kind]} }}" for kind in kinds)


def _by_node(fields: dict[str, str]) -> str:
    """Each node type's discount aliased ``discount``, with ``fields`` of each
    member that has them."""
    return " ".join(
        f"... on {node} {{ discount: {name} {{ __typename "
        f"{_members([k for k in kinds if k in fields], fields)} }} }}"
        for node, (name, kinds) in NODE_TYPES.items()
    )


_WHOLE = {kind: f"{_COMMON} {fields}" for kind, fields in TYPE_FIELDS.items()}
_NODE = f"id {METAFIELDS.select('metafields')}"
# ``$search`` is the window's ``updated_at`` bounds and ``created_at:>=``.
DISCOUNTS = (
    "query($search: String!, $after: String) { discountNodes("
    f"first: {DISCOUNT_PAGE_SIZE}, after: $after, query: $search, "
    "sortKey: CREATED_AT) "
    f"{{ nodes {{ {_NODE} discount {{ __typename "
    f"{_members(list(TYPE_FIELDS), _WHOLE)} }} }} {PAGE_INFO} }} }}"
)
# The ID of every discount: ``$search`` is ``created_at:>=``.
DISCOUNT_IDS = (
    "query($search: String!, $after: String) { discountNodes("
    f"first: {ID_PAGE_SIZE}, after: $after, query: $search, sortKey: CREATED_AT) "
    "{ nodes { id discount { __typename "
    f"{_members(list(TYPE_FIELDS), dict.fromkeys(TYPE_FIELDS, 'createdAt'))} }} }} "
    f"{PAGE_INFO} }} }}"
)
METAFIELDS_FOLLOW = follow_query("HasMetafields", "metafields", METAFIELDS)


def items_follow(side: str, name: str) -> str:
    """The rest of the ``name`` list of a discount's ``side``."""
    selection = (
        f"{side} {{ items {{ ... on {ITEM_LISTS[name]} {{ {name}("
        f"first: {ITEM_MORE}, after: $after) {_ID_PAGE} }} }} }}"
    )
    fields = dict.fromkeys(SIDES[side], selection)
    return (
        "query($id: ID!, $after: String) { node(id: $id) { id "
        f"{_by_node(fields)} }} }}"
    )


ITEMS_FOLLOW = {
    (side, name): items_follow(side, name) for side in SIDES for name in ITEM_LISTS
}
CODE_FIELDS = "id code createdAt createdBy { id }"


def _codes(first: int, order: str) -> str:
    """Each code discount type's ``codes`` connection, ``discount: codeDiscount``."""
    page = f"codes(first: {first}, {order}) {{ nodes {{ {CODE_FIELDS} }} {PAGE_INFO} }}"
    return (
        "discount: codeDiscount { __typename "
        + _members(CODE_TYPES, dict.fromkeys(CODE_TYPES, f"createdAt {page}"))
        + " }"
    )


# Code discounts, each with its newest codes: ``$search`` ends in
# ``created_at:>=``.
CODE_DISCOUNTS = (
    "query($search: String!, $after: String) { codeDiscountNodes("
    f"first: {CODE_DISCOUNT_PAGE_SIZE}, after: $after, query: $search, "
    "sortKey: CREATED_AT) "
    f"{{ nodes {{ id {_codes(CODE_FIRST, 'sortKey: ID, reverse: true')} }} "
    f"{PAGE_INFO} }} }}"
)


def _codes_by(order: str) -> str:
    """A code discount's codes past an ID in ``order``: ``$search`` is
    ``id:>N`` going up or ``id:<N`` going down."""
    return (
        "query($id: ID!, $search: String!) { node(id: $id) { id "
        "... on DiscountCodeNode { "
        f"{_codes(CODE_PAGE_SIZE, f'query: $search, {order}')} }} }} }}"
    )


CODES_AFTER = _codes_by("sortKey: ID")
CODES_BEFORE = _codes_by("sortKey: ID, reverse: true")
