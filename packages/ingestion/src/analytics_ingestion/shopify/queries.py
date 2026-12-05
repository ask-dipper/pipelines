"""Exact Admin GraphQL documents for the raw order source.

These strings are the source contract: the row mapping in ``model`` reads
exactly the fields they select.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal

API_VERSION = "2026-10"

# Order.transactions and Order.refunds are truncating arrays, not connections.
# Bounds come from a profile of a large production store, where no order had
# more than 140 transactions or 9 refunds. Both limits exceed the observed
# maximum plus 25% and were executed in bulk and point reads.
# Transactions are complete only when an EXACT transactionsCount equals the
# returned length; a refund array reaching its limit is always incomplete.
TRANSACTION_LIMIT = 250
REFUND_LIMIT = 50
# First page of each refund child connection in batched hydration reads.
REFUND_CHILD_PAGE = 25
REFUND_CHILD_FOLLOW_PAGE = 250
LINE_ITEM_PAGE = 250
REFUNDS_PER_HYDRATION_REQUEST = 50

MONEY = "{ shopMoney { amount currencyCode } presentmentMoney { amount currencyCode } }"
ADDRESS_FIELDS = (
    "firstName lastName company address1 address2 city province provinceCode "
    "zip country countryCodeV2 phone"
)
TAX_FIELDS = "title rate channelLiable priceSet MONEY"
ALLOCATION_FIELDS = "allocatedAmountSet MONEY discountApplication { index }"
DISCOUNT_FIELDS = (
    "__typename index allocationMethod targetSelection targetType "
    "value { __typename ... on MoneyV2 { amount currencyCode } "
    "... on PricingPercentageValue { percentage } } "
    "... on DiscountCodeApplication { code } "
    "... on ManualDiscountApplication { title description } "
    "... on AutomaticDiscountApplication { title } "
    "... on ScriptDiscountApplication { title }"
)
SHIPPING_FIELDS = (
    "id title code source isRemoved originalPriceSet MONEY "
    "discountedPriceSet MONEY currentDiscountedPriceSet MONEY "
    f"discountAllocations {{ {ALLOCATION_FIELDS} }} taxLines {{ {TAX_FIELDS} }}"
)
SALE_FIELDS = (
    "__typename id actionType lineType quantity totalAmount MONEY "
    "totalDiscountAmountAfterTaxes MONEY totalDiscountAmountBeforeTaxes MONEY "
    "totalTaxAmount MONEY "
    f"taxes {{ id amount MONEY taxLine {{ {TAX_FIELDS} }} }} "
    "... on ProductSale { lineItem { id } } "
    "... on GiftCardSale { lineItem { id } } "
    "... on TipSale { lineItem { id } } "
    "... on ShippingLineSale { shippingLine { id } } "
    "... on DutySale { duty { id } } "
    "... on FeeSale { fee { __typename id } } "
    "... on AdditionalFeeSale { additionalFee { id name price MONEY } }"
)
AGREEMENT_FIELDS = (
    "__typename id happenedAt reason "
    "... on RefundAgreement { refund { id } } "
    "... on ReturnAgreement { return { id } }"
)
# First-page sizes on the orders listing query. Most orders have 0–2 discount
# applications, 1 shipping line, 1–2 agreements, and N_lines + 1 sales. Keeping
# agreements at 3 and sales at 8 (24 static sale slots vs. 25 at 5x5) avoids
# raising the 1,000-point query cost while cutting sales_page follow-ups.
ORDER_CHILD_FIRST_PAGE: dict[str, int] = {
    "discountApplications": 3,
    "shippingLines": 2,
    "agreements": 3,
}
ORDER_SALES_FIRST_PAGE = 8

ORDER_FIELDS = (
    (
        "id name createdAt updatedAt processedAt test sourceName "
        "retailLocation { id name } cancelReason "
        "cancelledAt closedAt customer { id } displayFinancialStatus "
        "tags discountCodes email phone taxesIncluded "
        f"billingAddress {{ {ADDRESS_FIELDS} }} shippingAddress {{ {ADDRESS_FIELDS} }} "
        f"taxLines {{ {TAX_FIELDS} }} "
        "originalTotalPriceSet MONEY totalTaxSet MONEY totalShippingPriceSet MONEY "
        "displayFulfillmentStatus currencyCode presentmentCurrencyCode "
        "totalPriceSet MONEY currentTotalPriceSet MONEY subtotalPriceSet MONEY "
        "currentSubtotalPriceSet MONEY totalDiscountsSet MONEY "
        "currentTotalTaxSet MONEY totalRefundedSet MONEY "
        "transactionsCount { count precision } "
        "transactions(first: TRANSACTION_LIMIT) { id parentTransaction { id } "
        "createdAt processedAt kind status gateway test errorCode amountSet MONEY } "
        "refunds(first: REFUND_LIMIT) { id createdAt updatedAt processedAt note "
        "return { id } duties { amountSet MONEY originalDuty { id } } "
        "totalRefundedSet MONEY }"
    )
    .replace("TRANSACTION_LIMIT", str(TRANSACTION_LIMIT))
    .replace("REFUND_LIMIT", str(REFUND_LIMIT))
)

LINE_ITEM_FIELDS = (
    "id sku name quantity currentQuantity unfulfilledQuantity "
    "nonFulfillableQuantity requiresShipping originalUnitPriceSet MONEY "
    "discountedTotalSet MONEY product { id } variant { id } "
    "title variantTitle isGiftCard "
    f"discountAllocations {{ {ALLOCATION_FIELDS} }} taxLines {{ {TAX_FIELDS} }}"
)

REFUND_CHILD_FIELDS: dict[str, str] = {
    "refundLineItems": (
        "id quantity lineItem { id } subtotalSet MONEY totalTaxSet MONEY"
    ),
    "orderAdjustments": "id reason amountSet MONEY taxAmountSet MONEY",
    "refundShippingLines": (
        "id shippingLine { id } subtotalAmountSet MONEY taxAmountSet MONEY"
    ),
    "transactions": "id",
}

PAGE_INFO = "pageInfo { hasNextPage endCursor }"

ORDER_CHILD_FIELDS = {
    "discountApplications": DISCOUNT_FIELDS,
    "shippingLines": SHIPPING_FIELDS,
    "agreements": (
        AGREEMENT_FIELDS
        + f" sales(first: {ORDER_SALES_FIRST_PAGE}) {{ nodes {{ {SALE_FIELDS} }} "
        + f"{PAGE_INFO} }}"
    ),
}


def _order_connection(name: str, first: int, after: bool = False) -> str:
    args = f"first: {first}"
    if after:
        args += ", after: $after"
    if name == "shippingLines":
        args += ", includeRemovals: true"
    return (
        f"{name}({args}) {{ nodes {{ {_money(ORDER_CHILD_FIELDS[name])} }} "
        f"{PAGE_INFO} }}"
    )


def order_child_page_query(connection: str) -> str:
    return (
        "query($id: ID!, $after: String) { order(id: $id) { id "
        + _order_connection(connection, 100, after=True)
        + " } }"
    )


def agreement_sales_query() -> str:
    # SalesAgreement is not a Node. Resolve it through the owning order and
    # verify the returned identity; a silently ignored search must never mix sales.
    return (
        "query($id: ID!, $search: String!, $after: String) { order(id: $id) { id "
        "agreements(first: 2, query: $search) { nodes { id "
        f"sales(first: 100, after: $after) {{ nodes {{ {_money(SALE_FIELDS)} }} "
        f"{PAGE_INFO} }}"
        " } } } }"
    )


def _money(text: str) -> str:
    return text.replace("MONEY", MONEY)


WindowField = Literal["updated_at", "created_at"]


def format_instant(value: datetime) -> str:
    """Render an aware instant as UTC with second precision and a Z suffix."""
    if value.tzinfo is None:
        raise ValueError("Source instants must be timezone-aware")
    utc = value.astimezone(UTC)
    if utc.microsecond:
        raise ValueError("Source window bounds must be whole seconds")
    return utc.strftime("%Y-%m-%dT%H:%M:%SZ")


def search_window(field: WindowField, start: datetime, end: datetime) -> str:
    """Quoted half-open search; unquoted ISO colons change Shopify parsing."""
    lower, upper = format_instant(start), format_instant(end)
    if end <= start:
        raise ValueError("Source window end must follow its start")
    return f'{field}:>="{lower}" {field}:<"{upper}"'


SHOP_IDENTITY = (
    "query { shop { id myshopifyDomain } currentAppInstallation { "
    "accessScopes { handle } } }"
)


def refund_children_query() -> str:
    """First pages of refund components and payment links for several refunds."""
    parts = " ".join(
        f"{name}(first: {REFUND_CHILD_PAGE}) {{ nodes {{ {_money(fields)} }} "
        f"{PAGE_INFO} }}"
        for name, fields in REFUND_CHILD_FIELDS.items()
    )
    return (
        "query($ids: [ID!]!) { nodes(ids: $ids) { ... on Refund { id "
        + parts
        + " } } }"
    )


def refund_child_page_query(connection: str) -> str:
    """Follow-up page for one refund child connection."""
    fields = REFUND_CHILD_FIELDS[connection]
    return (
        "query($id: ID!, $after: String) { node(id: $id) { ... on Refund { "
        f"{connection}(first: {REFUND_CHILD_FOLLOW_PAGE}, after: $after) "
        f"{{ nodes {{ {_money(fields)} }} {PAGE_INFO} }} }} }} }}"
    )


# Order pages. Measured on 2026-10-14 against
# Shopify Plus (20,000-point bucket, 1,000 points/s): 50 orders with five line
# items and the first page of each commercial connection request 772 points of
# the 1,000-point query limit; 100 orders with ten line items exceed it.
# retailLocation, added later, costs an estimated point per order: about 822
# for a page of 50, not yet measured live.
PAGE_SIZE = 50
PAGE_LINE_ITEMS = 5


ID_PAGE_SIZE = 250


def orders_page_query() -> str:
    """One page of complete order headers with first child pages inline,
    sorted by creation time."""
    children = " ".join(
        _order_connection(name, ORDER_CHILD_FIRST_PAGE[name])
        for name in ORDER_CHILD_FIELDS
    )
    return _listing(
        PAGE_SIZE,
        _money(ORDER_FIELDS)
        + f" {children} lineItems(first: {PAGE_LINE_ITEMS}) {{ nodes {{ "
        + _money(LINE_ITEM_FIELDS)
        + f" }} {PAGE_INFO} }}",
    )


def ids_page_query() -> str:
    """One page of order IDs, sorted by creation time."""
    return _listing(ID_PAGE_SIZE, "id createdAt processedAt")


def ids_newest_query() -> str:
    """Newest matching order's creation time, to bound parallel ID slices."""
    return (
        "query($search: String!) { orders(first: 1, query: $search, "
        "sortKey: CREATED_AT, reverse: true) { nodes { id createdAt } } }"
    )


def _listing(size: int, fragment: str) -> str:
    return (
        f"query($search: String!, $after: String) {{ orders(first: {size}, "
        "after: $after, query: $search, sortKey: CREATED_AT) "
        f"{{ nodes {{ {fragment} }} {PAGE_INFO} }} }}"
    )


def order_lines_page_query() -> str:
    """Follow-up line items for one order beyond the inline first page."""
    return (
        "query($id: ID!, $after: String) { order(id: $id) { id "
        f"lineItems(first: {LINE_ITEM_PAGE}, after: $after) {{ nodes {{ "
        + _money(LINE_ITEM_FIELDS)
        + f" }} {PAGE_INFO} }} }} }}"
    )


# Fulfillment and attribution data of an order is
# read for each page's orders in batched ``nodes`` reads: adding it to the
# order page would take that page past the 1,000-point query limit. Live logs
# on a Plus store showed ~60 requested points for 10 orders, so a full page of
# 50 orders fits comfortably in one request. Selecting ``fulfillmentsCount``
# alongside ``fulfillments(first: 5)`` verifies split shipments inline without
# an extra ``order_fulfillments`` read.
EXTRAS_PER_REQUEST = 50
EXTRA_FIRST_PAGE = 2
EXTRA_FULFILLMENT_PAGE = 5
EXTRA_LINE_PAGE = 5
EXTRA_METAFIELD_PAGE = 10
EXTRA_FOLLOW_PAGE = 50
# Order.fulfillments is a truncating array, not a connection: an inline list
# at EXTRA_FIRST_PAGE is reread up to FULFILLMENT_LIMIT with fulfillmentsCount;
# orders beyond that paginate FulfillmentOrder.fulfillments instead.
FULFILLMENT_LIMIT = 40
FULFILLMENT_ORDER_FULFILLMENT_PAGE = 25

VISIT_FIELDS = (
    "id occurredAt source sourceType sourceDescription landingPage referrerUrl "
    "referralCode utmParameters { source medium campaign content term }"
)
ATTRIBUTION_FIELDS = (
    "note sourceIdentifier customAttributes { key value } app { id name } "
    "channelInformation { channelId app { id title } } "
    "customerJourneySummary { ready customerOrderIndex daysToConversion "
    f"momentsCount {{ count precision }} firstVisit {{ {VISIT_FIELDS} }} "
    f"lastVisit {{ {VISIT_FIELDS} }} }}"
)
FULFILLMENT_LINE_FIELDS = "id quantity lineItem { id }"
FULFILLMENT_FIELDS = (
    "id name status displayStatus createdAt updatedAt deliveredAt "
    "estimatedDeliveryAt inTransitAt totalQuantity location { id } "
    "service { handle serviceName } trackingInfo { company number url } "
    f"fulfillmentLineItems(first: {EXTRA_LINE_PAGE}) "
    f"{{ nodes {{ {FULFILLMENT_LINE_FIELDS} }} {PAGE_INFO} }}"
)
FULFILLMENT_ORDER_LINE_FIELDS = "id totalQuantity remainingQuantity lineItem { id }"
FULFILLMENT_ORDER_FIELDS = (
    "id status requestStatus createdAt updatedAt fulfillAt fulfillBy "
    "assignedLocation { name location { id } } "
    "deliveryMethod { methodType serviceCode presentedName } "
    "fulfillmentHolds { reason reasonNotes } "
    f"lineItems(first: {EXTRA_LINE_PAGE}) "
    f"{{ nodes {{ {FULFILLMENT_ORDER_LINE_FIELDS} }} {PAGE_INFO} }}"
)
METAFIELD_FIELDS = "id namespace key type value createdAt updatedAt"
# Order connection -> its node fields; each follows with order_extra_page_query.
EXTRA_CONNECTIONS = {
    "fulfillmentOrders": FULFILLMENT_ORDER_FIELDS,
    "metafields": METAFIELD_FIELDS,
}
# Node type -> (its line connection, the line fields).
EXTRA_LINES = {
    "FulfillmentOrder": ("lineItems", FULFILLMENT_ORDER_LINE_FIELDS),
    "Fulfillment": ("fulfillmentLineItems", FULFILLMENT_LINE_FIELDS),
}


def order_extras_query() -> str:
    """Attribution, fulfillments, fulfillment orders and metafields of
    several orders, with first pages of their lists."""
    return (
        "query($ids: [ID!]!) { nodes(ids: $ids) { ... on Order { id updatedAt "
        f"{ATTRIBUTION_FIELDS} "
        "fulfillmentsCount { count precision } "
        f"fulfillments(first: {EXTRA_FULFILLMENT_PAGE}) {{ {FULFILLMENT_FIELDS} }} "
        f"fulfillmentOrders(first: {EXTRA_FIRST_PAGE}) {{ nodes {{ "
        f"{FULFILLMENT_ORDER_FIELDS} }} {PAGE_INFO} }} "
        f"metafields(first: {EXTRA_METAFIELD_PAGE}) {{ nodes {{ {METAFIELD_FIELDS} }} "
        f"{PAGE_INFO} }} }} }} }}"
    )


def order_fulfillments_query() -> str:
    """Every fulfillment of one order up to ``FULFILLMENT_LIMIT``, with its count."""
    return (
        "query($id: ID!) { order(id: $id) { id updatedAt "
        "fulfillmentsCount { count precision } "
        f"fulfillments(first: {FULFILLMENT_LIMIT}) {{ {FULFILLMENT_FIELDS} }} }} }}"
    )


def fulfillment_order_fulfillments_query() -> str:
    """One page of fulfillments of a fulfillment order, with its order version."""
    return (
        "query($id: ID!, $after: String) { node(id: $id) { "
        "... on FulfillmentOrder { order { id updatedAt } "
        f"fulfillments(first: {FULFILLMENT_ORDER_FULFILLMENT_PAGE}, after: $after) "
        f"{{ nodes {{ {FULFILLMENT_FIELDS} }} {PAGE_INFO} }} }} }} }}"
    )


def order_extra_page_query(connection: str) -> str:
    """A following page of one order's fulfillment orders or metafields."""
    return (
        "query($id: ID!, $after: String) { order(id: $id) { id updatedAt "
        f"{connection}(first: {EXTRA_FOLLOW_PAGE}, after: $after) {{ nodes {{ "
        f"{EXTRA_CONNECTIONS[connection]} }} {PAGE_INFO} }} }} }}"
    )


def extra_lines_query(kind: str) -> str:
    """A following page of the lines of a fulfillment order or fulfillment."""
    connection, fields = EXTRA_LINES[kind]
    return (
        f"query($id: ID!, $after: String) {{ node(id: $id) {{ ... on {kind} {{ "
        f"{connection}(first: 100, after: $after) {{ nodes {{ {fields} }} "
        f"{PAGE_INFO} }} }} }} }}"
    )
