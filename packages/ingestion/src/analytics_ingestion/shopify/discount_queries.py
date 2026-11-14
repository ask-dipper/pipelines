"""Exact Admin GraphQL documents for the raw discount source.

``discountNodes`` lists code and automatic discounts; ``codeDiscountNodes``
lists code discounts again for their redeem codes. Both page by ``updated_at``
(``windows.WindowRoots``), which sits in each member of the ``discount`` (or
``codeDiscount``) union. A listed ID names a ``DiscountCodeNode`` or a
``DiscountAutomaticNode``; reads by ID select both, aliasing each one's
discount as ``discount``.

A discount's codes come in ascending ID order. The listing carries the first
few; the rest are read by ``id:>`` searches, so no read relies on a cursor
past Shopify's 25,000-node limit, and a run reads only codes newer than those
already loaded.

Values Shopify changes without an edit are left out, so they add no versions:
usage counts (``asyncUsageCount``, ``codesCount``, ``totalSales``), ``status``
(it follows ``startsAt`` and ``endsAt``), ``summary``, ``shortSummary``,
``hasTimelineComment``, ``errorHistory``, ``rollouts`` and ``events``. So are
``shareableUrls``, which follow from the codes.

Fields of the same name must have the same type in every union member, so
the code discounts' nullable ``recurringCycleLimit`` is aliased
``codeRecurringCycleLimit``. Page sizes keep every document under Shopify's
1,000-point limit for one query. Changing a selection changes
``DISCOUNT_QUERY_VERSION`` automatically.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence

from analytics_ingestion.shopify.product_queries import (
    METAFIELD_FIELDS,
    Nested,
    follow_query,
)
from analytics_ingestion.shopify.queries import API_VERSION, PAGE_INFO

DISCOUNT_PAGE_SIZE = 40
CODE_DISCOUNT_PAGE_SIZE = 100
# The first page of each product, variant or collection list of a discount,
# and of the rest read by discount ID.
ITEM_FIRST = 5
ITEM_MORE = 250
# Codes listed with their discount, and per read of the rest.
CODE_FIRST = 10
CODE_MORE = 250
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

_MONEY = "{ amount currencyCode }"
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
    f"... on DiscountAmount {{ amount {_MONEY} appliesOnEachItem }}"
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
    f"... on DiscountMinimumSubtotal {{ greaterThanOrEqualToSubtotal {_MONEY} }} }}"
)
_SHIPPING = (
    f"maximumShippingPrice {_MONEY} destinationSelection {{ __typename "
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
DISCOUNTS = (
    "query($search: String, $after: String) { discountNodes("
    f"first: {DISCOUNT_PAGE_SIZE}, after: $after, query: $search, "
    f"sortKey: UPDATED_AT) {{ nodes {{ {_NODE} discount {{ __typename "
    f"{_members(list(TYPE_FIELDS), _WHOLE)} }} }} {PAGE_INFO} }} }}"
)
DISCOUNTS_BY_ID = (
    "query($ids: [ID!]!) { nodes(ids: $ids) { "
    + " ".join(
        f"... on {node} {{ {_NODE} discount: {name} {{ __typename "
        f"{_members(kinds, _WHOLE)} }} }}"
        for node, (name, kinds) in NODE_TYPES.items()
    )
    + " } }"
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
CODE_DISCOUNTS = (
    "query($search: String, $after: String) { codeDiscountNodes("
    f"first: {CODE_DISCOUNT_PAGE_SIZE}, after: $after, query: $search, "
    "sortKey: UPDATED_AT) { nodes { id discount: codeDiscount { __typename "
    + _members(
        CODE_TYPES,
        dict.fromkeys(
            CODE_TYPES,
            f"updatedAt codes(first: {CODE_FIRST}, sortKey: ID) "
            f"{{ nodes {{ {CODE_FIELDS} }} {PAGE_INFO} }}",
        ),
    )
    + f" }} }} {PAGE_INFO} }} }}"
)
# Codes after an ID: ``$search`` is ``id:>N``.
CODES_AFTER = (
    "query($id: ID!, $search: String!) { node(id: $id) { id "
    "... on DiscountCodeNode { discount: codeDiscount { __typename "
    + _members(
        CODE_TYPES,
        dict.fromkeys(
            CODE_TYPES,
            f"codes(first: {CODE_MORE}, query: $search, sortKey: ID) "
            f"{{ nodes {{ {CODE_FIELDS} }} {PAGE_INFO} }}",
        ),
    )
    + " } } } }"
)


def query_version() -> str:
    material = "|".join(
        [
            API_VERSION,
            DISCOUNTS,
            DISCOUNTS_BY_ID,
            METAFIELDS_FOLLOW,
            *ITEMS_FOLLOW.values(),
            CODE_DISCOUNTS,
            CODES_AFTER,
        ]
    )
    return hashlib.sha256(material.encode()).hexdigest()[:12]


DISCOUNT_QUERY_VERSION = query_version()
