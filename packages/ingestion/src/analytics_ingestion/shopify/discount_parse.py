"""Parse complete discount nodes and redeem codes into raw rows.

A discount reaches the parser with its metafields and item lists already read
to their last page and replaced by the lists of their nodes. Each discount
type selects only some fields (``discount_queries.TYPE_FIELDS``); a field a
type does not select parses as null. A selected field must be present, so a
missing value raises ``ContractError``.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from decimal import Decimal

from analytics_ingestion.shopify.discount_queries import (
    AUTOMATIC_TYPES,
    CODE_TYPES,
    ITEM_LISTS,
)
from analytics_ingestion.shopify.errors import ContractError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_list,
    as_object,
    gid,
    objects,
    optional_bool,
    optional_instant,
    optional_int,
    optional_object,
    optional_ref,
    optional_str,
    parse_decimal,
    required_bool,
    required_instant,
    required_str,
)
from analytics_ingestion.shopify.pipeline import Row
from analytics_ingestion.shopify.product_parse import (
    metafield_rows,
    money_amount,
    money_currency,
    number_value,
    tag_rows,
)

# Each item list's global ID type.
_ITEM_KINDS = {
    "products": "Product",
    "productVariants": "ProductVariant",
    "collections": "Collection",
}
_BUYERS = {
    "DiscountBuyerSelectionAll": None,
    "DiscountCustomers": ("customers", "Customer"),
    "DiscountCustomerSegments": ("segments", "Segment"),
}


def _when[T](
    data: JsonObject | None, field: str, read: Callable[[JsonObject, str], T]
) -> T | None:
    """``read`` of a field only some discount types select."""
    return None if data is None or field not in data else read(data, field)


def _count(data: JsonObject, field: str) -> int | None:
    """A nullable ``UnsignedInt64``, which Shopify sends as a string."""
    value = optional_str(data, field)
    if value is None:
        return None
    if not value.isdecimal():
        raise ContractError(f"Expected unsigned integer string: {field}")
    return int(value)


def _strings(data: JsonObject, field: str) -> list[str]:
    values = as_list(data.get(field), field)
    if not all(isinstance(value, str) and value for value in values):
        raise ContractError(f"Expected nonempty strings: {field}")
    return [str(value) for value in values]


def _reduction(value: JsonObject) -> Row:
    """A percentage or an amount off, with its type."""
    kind = required_str(value, "__typename")
    row: Row = {
        "value_type": kind,
        "percentage": None,
        "amount": None,
        "currency_code": None,
        "applies_on_each_item": None,
    }
    if kind == "DiscountPercentage":
        row["percentage"] = number_value(value, "percentage")
    elif kind == "DiscountAmount":
        row["amount"] = money_amount(value, "amount")
        row["currency_code"] = money_currency(value, "amount")
        row["applies_on_each_item"] = required_bool(value, "appliesOnEachItem")
    elif kind != "DiscountOnQuantity":
        raise ContractError(f"Unknown discount value: {kind}")
    return row


def _items(keys: Row, side: str, items: JsonObject) -> tuple[str, list[Row]]:
    rows: list[Row] = []
    for name, kind in _ITEM_KINDS.items():
        if name not in items:
            continue
        for position, item in enumerate(objects(items[name], name)):
            item_id = gid(item.get("id"), kind, f"{name}.id")
            rows.append(
                {**keys, "side": side, "position": position, "item_id": item_id}
            )
    kind = required_str(items, "__typename")
    if kind not in {"AllDiscountItems", *ITEM_LISTS.values()}:
        raise ContractError(f"Unknown discount items: {kind}")
    return kind, rows


def _gets(keys: Row, discount: JsonObject) -> tuple[Row, list[Row]]:
    gets = _when(discount, "customerGets", optional_object)
    if gets is None:
        return {}, []
    value = as_object(gets.get("value"), "value")
    reduction = _reduction(value)
    effect_type = quantity = None
    if reduction["value_type"] == "DiscountOnQuantity":
        quantity = _count(as_object(value.get("quantity"), "quantity"), "quantity")
        effect = _reduction(as_object(value.get("effect"), "effect"))
        effect_type = effect.pop("value_type")
        reduction.update(effect)
    items_type, rows = _items(
        keys, "customer_gets", as_object(gets.get("items"), "items")
    )
    return {
        **{f"gets_{name}": found for name, found in reduction.items()},
        "gets_effect_type": effect_type,
        "gets_quantity": quantity,
        "gets_items_type": items_type,
        "applies_on_one_time_purchase": optional_bool(gets, "appliesOnOneTimePurchase"),
        "applies_on_subscription": optional_bool(gets, "appliesOnSubscription"),
    }, rows


def _buys(keys: Row, discount: JsonObject) -> tuple[Row, list[Row]]:
    buys = _when(discount, "customerBuys", optional_object)
    if buys is None:
        return {}, []
    value = as_object(buys.get("value"), "value")
    kind = required_str(value, "__typename")
    quantity: int | None = None
    amount: Decimal | None = None
    if kind == "DiscountQuantity":
        quantity = _count(value, "quantity")
    elif kind == "DiscountPurchaseAmount":
        amount = parse_decimal(value.get("amount"), "amount")
    else:
        raise ContractError(f"Unknown buy requirement: {kind}")
    items_type, rows = _items(
        keys, "customer_buys", as_object(buys.get("items"), "items")
    )
    return {
        "buys_value_type": kind,
        "buys_quantity": quantity,
        "buys_amount": amount,
        "buys_is_one_time_purchase": required_bool(buys, "isOneTimePurchase"),
        "buys_is_subscription": required_bool(buys, "isSubscription"),
        "buys_items_type": items_type,
    }, rows


def _buyers(keys: Row, discount: JsonObject) -> tuple[str, list[Row]]:
    context = as_object(discount.get("context"), "context")
    kind = required_str(context, "__typename")
    if kind not in _BUYERS:
        raise ContractError(f"Unknown buyer selection: {kind}")
    listed = _BUYERS[kind]
    if listed is None:
        return kind, []
    name, owner = listed
    return kind, [
        {**keys, "position": position, "buyer_id": gid(item.get("id"), owner, name)}
        for position, item in enumerate(objects(context.get(name), name))
    ]


def _shipping(keys: Row, discount: JsonObject) -> tuple[Row, list[Row]]:
    destination = _when(discount, "destinationSelection", optional_object)
    kind = None if destination is None else required_str(destination, "__typename")
    countries = _when(destination, "countries", _strings) or []
    return {
        "max_shipping_price_amount": _when(
            discount, "maximumShippingPrice", money_amount
        ),
        "max_shipping_price_currency_code": _when(
            discount, "maximumShippingPrice", money_currency
        ),
        "destination_type": kind,
        "destination_includes_rest_of_world": _when(
            destination, "includeRestOfWorld", optional_bool
        ),
        "destination_all_countries": _when(destination, "allCountries", optional_bool),
    }, [
        {**keys, "position": position, "country_code": code}
        for position, code in enumerate(countries)
    ]


def _minimum(discount: JsonObject) -> Row:
    minimum = _when(discount, "minimumRequirement", optional_object)
    return {
        "minimum_type": None
        if minimum is None
        else required_str(minimum, "__typename"),
        "minimum_quantity": _when(minimum, "greaterThanOrEqualToQuantity", _count),
        "minimum_subtotal_amount": _when(
            minimum, "greaterThanOrEqualToSubtotal", money_amount
        ),
        "minimum_subtotal_currency_code": _when(
            minimum, "greaterThanOrEqualToSubtotal", money_currency
        ),
    }


def _app(discount: JsonObject) -> Row:
    app_type = _when(discount, "appDiscountType", optional_object)
    app = None if app_type is None else as_object(app_type.get("app"), "app")
    return {
        "app_id": None if app is None else gid(app.get("id"), "App", "app.id"),
        "app_title": _when(app, "title", optional_str),
        "app_key": _when(app_type, "appKey", optional_str),
        "app_function_id": _when(app_type, "functionId", optional_str),
        "app_discount_title": _when(app_type, "title", optional_str),
        "app_discount_description": _when(app_type, "description", optional_str),
    }


def discount_updated_at(node: JsonObject) -> datetime:
    """``updatedAt`` of a discount node's ``discount``."""
    return required_instant(as_object(node.get("discount"), "discount"), "updatedAt")


def parse_discount(shop_id: str, node: JsonObject) -> Row:
    discount = as_object(node.get("discount"), "discount")
    kind = required_str(discount, "__typename")
    if kind in CODE_TYPES:
        method, node_kind = "code", "DiscountCodeNode"
    elif kind in AUTOMATIC_TYPES:
        method, node_kind = "automatic", "DiscountAutomaticNode"
    else:
        raise ContractError(f"Unknown discount type: {kind}")
    discount_id = gid(node.get("id"), node_kind, "id")
    updated = required_instant(discount, "updatedAt")
    keys: Row = {
        "shop_id": shop_id,
        "discount_id": discount_id,
        "discount_updated_at": updated,
    }
    combines = as_object(discount.get("combinesWith"), "combinesWith")
    buyer_selection, buyers = _buyers(keys, discount)
    gets, gets_items = _gets(keys, discount)
    buys, buys_items = _buys(keys, discount)
    shipping, countries = _shipping(keys, discount)
    recurring = _when(discount, "codeRecurringCycleLimit", optional_int)
    if recurring is None:
        recurring = _when(discount, "recurringCycleLimit", optional_int)
    return {
        "shop_id": shop_id,
        "discount_id": discount_id,
        "updated_at": updated,
        "method": method,
        "discount_type": kind,
        "title": required_str(discount, "title"),
        "created_at": required_instant(discount, "createdAt"),
        "starts_at": required_instant(discount, "startsAt"),
        "ends_at": optional_instant(discount, "endsAt"),
        "combines_with_order_discounts": required_bool(combines, "orderDiscounts"),
        "combines_with_product_discounts": required_bool(combines, "productDiscounts"),
        "combines_with_shipping_discounts": required_bool(
            combines, "shippingDiscounts"
        ),
        "buyer_selection": buyer_selection,
        "applies_once_per_customer": _when(
            discount, "appliesOncePerCustomer", optional_bool
        ),
        "usage_limit": _when(discount, "usageLimit", optional_int),
        "recurring_cycle_limit": recurring,
        "uses_per_order_limit": _when(discount, "usesPerOrderLimit", optional_int),
        "applies_on_one_time_purchase": _when(
            discount, "appliesOnOneTimePurchase", optional_bool
        ),
        "applies_on_subscription": _when(
            discount, "appliesOnSubscription", optional_bool
        ),
        **gets,
        **buys,
        **_minimum(discount),
        **shipping,
        **_app(discount),
        "tags": tag_rows(keys, discount),
        "classes": [
            {**keys, "position": position, "discount_class": name}
            for position, name in enumerate(_strings(discount, "discountClasses"))
        ],
        "buyers": buyers,
        "items": gets_items + buys_items,
        "countries": countries,
        "metafields": metafield_rows(keys, node),
    }


def parse_code(
    shop_id: str, discount_id: str, updated: datetime, node: JsonObject
) -> Row:
    """A redeem code of ``discount_id``, read when it was at ``updated``."""
    return {
        "shop_id": shop_id,
        "code_id": gid(node.get("id"), "DiscountRedeemCode", "code.id"),
        "discount_id": discount_id,
        "updated_at": updated,
        "code": required_str(node, "code"),
        "created_at": optional_instant(node, "createdAt"),
        "created_by_app_id": optional_ref(node, "createdBy", "App"),
    }
