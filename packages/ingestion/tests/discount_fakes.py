"""Deterministic Admin GraphQL fake for offline discount tests."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from analytics_ingestion.shopify.client import HttpResponse
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
)
from tests.extras_fakes import nodes_page
from tests.shopify_fakes import (
    graphql_post,
    matches_window,
    objs,
    scopes_reply,
)

CODE_NODE = "gid://shopify/DiscountCodeNode/"
AUTOMATIC_NODE = "gid://shopify/DiscountAutomaticNode/"
SIDES = ("customerGets", "customerBuys")
ITEM_LISTS = ("products", "productVariants", "collections")


def code(
    number: int, text: str | None = None, created: str = "2026-10-01T00:10:00Z"
) -> JsonObject:
    return {
        "id": f"gid://shopify/DiscountRedeemCode/{number}",
        "code": text or f"CODE{number}",
        "createdAt": created,
        "createdBy": {"id": "gid://shopify/App/9"},
    }


def _common(title: str, updated: str, ends: str | None) -> JsonObject:
    return {
        "title": title,
        "createdAt": "2026-09-01T00:00:00Z",
        "updatedAt": updated,
        "startsAt": "2026-09-01T00:00:00Z",
        "endsAt": ends,
        "tags": [],
        "discountClasses": ["PRODUCT"],
        "combinesWith": {
            "orderDiscounts": True,
            "productDiscounts": False,
            "shippingDiscounts": True,
        },
        "context": {"__typename": "DiscountBuyerSelectionAll", "all": "ALL"},
    }


def _items(kind: str, ids: list[str]) -> JsonObject:
    if kind == "DiscountCollections":
        return {"__typename": kind, "collections": [{"id": i} for i in ids]}
    if kind == "DiscountProducts":
        return {
            "__typename": kind,
            "products": [{"id": i} for i in ids if "/Product/" in i],
            "productVariants": [{"id": i} for i in ids if "/ProductVariant/" in i],
        }
    return {"__typename": "AllDiscountItems"}


def basic_code(
    number: int,
    updated: str = "2026-10-01T00:30:00Z",
    title: str = "WELCOME",
    percentage: float = 0.35,
    codes: list[JsonObject] | None = None,
    products: list[int] | None = None,
    ends: str | None = None,
    metafields: list[JsonObject] | None = None,
) -> JsonObject:
    """A code discount: ``percentage`` off ``products``, or off everything."""
    ids = [f"gid://shopify/Product/{n}" for n in products or []]
    return {
        "id": f"{CODE_NODE}{number}",
        "metafields": metafields or [],
        "codes": codes if codes is not None else [code(number * 1000)],
        "discount": {
            "__typename": "DiscountCodeBasic",
            **_common(title, updated, ends),
            "context": {
                "__typename": "DiscountCustomers",
                "customers": [{"id": "gid://shopify/Customer/5"}],
            },
            "appliesOncePerCustomer": True,
            "usageLimit": 1,
            "codeRecurringCycleLimit": None,
            "customerGets": {
                "appliesOnOneTimePurchase": True,
                "appliesOnSubscription": False,
                "items": _items("DiscountProducts" if ids else "", ids),
                "value": {"__typename": "DiscountPercentage", "percentage": percentage},
            },
            "minimumRequirement": {
                "__typename": "DiscountMinimumSubtotal",
                "greaterThanOrEqualToSubtotal": {
                    "amount": "50.0",
                    "currencyCode": "USD",
                },
            },
        },
    }


def free_shipping_code(
    number: int, updated: str = "2026-10-01T00:30:00Z"
) -> JsonObject:
    return {
        "id": f"{CODE_NODE}{number}",
        "metafields": [],
        "codes": [code(number * 1000, "SHIPFREE")],
        "discount": {
            "__typename": "DiscountCodeFreeShipping",
            **_common("Free shipping", updated, None),
            "discountClasses": ["SHIPPING"],
            "appliesOncePerCustomer": False,
            "usageLimit": None,
            "codeRecurringCycleLimit": 1,
            "appliesOnOneTimePurchase": True,
            "appliesOnSubscription": True,
            "minimumRequirement": {
                "__typename": "DiscountMinimumQuantity",
                "greaterThanOrEqualToQuantity": "2",
            },
            "maximumShippingPrice": {"amount": "20.0", "currencyCode": "USD"},
            "destinationSelection": {
                "__typename": "DiscountCountries",
                "countries": ["US", "CA"],
                "includeRestOfWorld": False,
            },
        },
    }


def bxgy_automatic(
    number: int,
    updated: str = "2026-10-01T00:30:00Z",
    buys: list[int] | None = None,
    gets: list[int] | None = None,
) -> JsonObject:
    """Buy two from ``buys`` collections, get one from ``gets`` free."""
    return {
        "id": f"{AUTOMATIC_NODE}{number}",
        "metafields": [],
        "discount": {
            "__typename": "DiscountAutomaticBxgy",
            **_common("BOGO", updated, "2026-12-01T00:00:00Z"),
            "usesPerOrderLimit": 1,
            "customerGets": {
                "appliesOnOneTimePurchase": True,
                "appliesOnSubscription": False,
                "items": _items(
                    "DiscountCollections",
                    [f"gid://shopify/Collection/{n}" for n in gets or [1]],
                ),
                "value": {
                    "__typename": "DiscountOnQuantity",
                    "quantity": {"quantity": "1"},
                    "effect": {"__typename": "DiscountPercentage", "percentage": 1.0},
                },
            },
            "customerBuys": {
                "isOneTimePurchase": True,
                "isSubscription": False,
                "items": _items(
                    "DiscountCollections",
                    [f"gid://shopify/Collection/{n}" for n in buys or [1]],
                ),
                "value": {"__typename": "DiscountQuantity", "quantity": "2"},
            },
        },
    }


def app_automatic(number: int, updated: str = "2026-10-01T00:30:00Z") -> JsonObject:
    return {
        "id": f"{AUTOMATIC_NODE}{number}",
        "metafields": [],
        "discount": {
            "__typename": "DiscountAutomaticApp",
            **_common("Bundles", updated, None),
            "recurringCycleLimit": 1,
            "appliesOnOneTimePurchase": True,
            "appliesOnSubscription": True,
            "appDiscountType": {
                "app": {"id": "gid://shopify/App/7", "title": "Bundler"},
                "appKey": "bundler-key",
                "functionId": "function-1",
                "title": "Bundle discount",
                "description": None,
            },
        },
    }


def _number(identity: object) -> int:
    return int(str(identity).rsplit("/", 1)[1])


@dataclass
class FakeDiscountShop:
    """In-memory shop; tests mutate fields to inject source behavior.
    ``child_size`` is the page size of every nested connection and
    ``code_size`` of each page of codes."""

    discounts: dict[str, JsonObject] = field(default_factory=dict)
    scopes: list[str] = field(default_factory=lambda: ["read_discounts"])
    page_size: int = 50
    child_size: int = 50
    code_size: int = 50
    on_follow: Callable[[FakeDiscountShop], None] | None = None
    calls: list[str] = field(default_factory=list)

    def add(self, data: JsonObject) -> None:
        self.discounts[str(data["id"])] = data

    def post(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse:
        del url, headers, timeout
        return graphql_post(body, self._route)

    def _route(self, query: str, variables: JsonObject) -> JsonObject:
        if "currentAppInstallation" in query:
            return scopes_reply(self.scopes)
        if "node(id" in query:
            return self._follow(query, variables)
        if "{ discountNodes(first" in query:
            self.calls.append("discountNodes_page")
            search = str(variables["search"])
            match = re.search(r"id:>(\d+)", search)
            assert match is not None
            matching = [
                self._shape(n)
                for n in sorted(self.discounts.values(), key=lambda n: _number(n["id"]))
                if _number(n["id"]) > int(match[1]) and _matches(n, search)
            ]
            return {"discountNodes": _id_page(matching, variables, self.page_size)}
        if "{ codeDiscountNodes(first" in query:
            self.calls.append("codeDiscountNodes_page")
            search = str(variables["search"])
            match = re.search(r"id:>(\d+)", search)
            assert match is not None
            listed = [
                _codes_shape(n, self.code_size)
                for n in sorted(self.discounts.values(), key=lambda n: _number(n["id"]))
                if "codes" in n
                and _number(n["id"]) > int(match[1])
                and _matches(n, search)
            ]
            return {"codeDiscountNodes": _id_page(listed, variables, self.page_size)}
        raise AssertionError(f"unrouted query: {query[:60]}")

    def _follow(self, query: str, variables: JsonObject) -> JsonObject:
        self.calls.append("follow")
        if self.on_follow is not None:
            self.on_follow(self)
        identity = str(variables["id"])
        data = self.discounts.get(identity)
        if data is None:
            return {"node": None}
        if "codes(first" in query:
            self.calls.append("codes")
            match = re.fullmatch(r"id:([<>])(\d+)", str(variables["search"]))
            assert match is not None
            at, codes = int(match[2]), objs(data["codes"])
            if match[1] == "<":
                codes = [c for c in codes[::-1] if _number(c["id"]) < at]
            else:
                codes = [c for c in codes if _number(c["id"]) > at]
            page = _id_page(codes, variables, self.code_size)
            discount = {"__typename": _discount(data)["__typename"], "codes": page}
            return {"node": {"id": identity, "discount": discount}}
        start = int(str(variables["after"]))
        if "metafields(first" in query:
            nodes = objs(data["metafields"])
            return {
                "node": {
                    "id": identity,
                    "metafields": nodes_page(nodes, start, self.child_size),
                }
            }
        match = re.search(r"(customer\w+) \{ items \{ \.\.\. on \w+ \{ (\w+)\(", query)
        assert match is not None
        side, name = match[1], match[2]
        discount = _discount(data)
        items = as_object(as_object(discount[side], side)["items"], "items")
        page: JsonObject = {}
        if name in items:
            page = {name: nodes_page(objs(items[name]), start, self.child_size)}
        return {
            "node": {
                "id": identity,
                "discount": {
                    "__typename": discount["__typename"],
                    side: {"items": page},
                },
            }
        }

    def _shape(self, data: JsonObject) -> JsonObject:
        """A discount node as the listing and by-ID reads serve it."""
        discount = dict(_discount(data))
        for side in SIDES:
            if side not in discount:
                continue
            shaped = dict(as_object(discount[side], side))
            items = dict(as_object(shaped["items"], "items"))
            for name in ITEM_LISTS:
                if name in items:
                    items[name] = nodes_page(objs(items[name]), 0, self.child_size)
            shaped["items"] = items
            discount[side] = shaped
        return {
            "id": data["id"],
            "metafields": nodes_page(objs(data["metafields"]), 0, self.child_size),
            "discount": discount,
        }


def _id_page(nodes: list[JsonObject], variables: JsonObject, size: int) -> JsonObject:
    """One page of a search's ``nodes``, in the order given, past the
    ``after`` cursor: the ID number of the last node of the page before."""
    after = variables.get("after")
    if after is not None:
        index = [_number(n["id"]) for n in nodes].index(int(str(after)))
        nodes = nodes[index + 1 :]
    page = nodes[:size]
    more = len(nodes) > size
    return {
        "nodes": page,
        "pageInfo": {
            "hasNextPage": more,
            "endCursor": str(_number(page[-1]["id"])) if more else None,
        },
    }


def _codes_shape(data: JsonObject, size: int) -> JsonObject:
    """A code discount as its listing serves it, with its newest codes first."""
    discount = _discount(data)
    return {
        "id": data["id"],
        "discount": {
            "__typename": discount["__typename"],
            "codes": nodes_page(objs(data["codes"])[::-1], 0, size),
        },
    }


def _discount(data: JsonObject) -> JsonObject:
    return as_object(data["discount"], "discount")


def _updated(data: JsonObject) -> str:
    return str(_discount(data)["updatedAt"])


def _matches(data: JsonObject, search: str) -> bool:
    # The fake's discounts with an end date have ended.
    usable = "status:active" not in search or _discount(data)["endsAt"] is None
    return usable and matches_window(_updated(data), search)
