"""Parse complete catalog nodes into raw rows.

A node reaches the parser with every nested connection already read to its
last page and replaced by the list of its nodes. A selected field must be
present, so a missing value raises ``ContractError``.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation

from analytics_ingestion.shopify.errors import ContractError
from analytics_ingestion.shopify.jsonvalue import (
    DECIMAL_SCALE,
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
    required_int,
    required_str,
    selected_value,
)
from analytics_ingestion.shopify.pipeline import Row
from analytics_ingestion.shopify.product_model import metafield_is_collected


def _count(node: JsonObject, field: str) -> int | None:
    count = optional_object(node, field)
    return None if count is None else required_int(count, "count")


def _amount(node: JsonObject | None, field: str) -> Decimal | None:
    """The amount of a nullable money object ``field`` of ``node``."""
    money = None if node is None else optional_object(node, field)
    return None if money is None else parse_decimal(money.get("amount"), field)


def _currency(node: JsonObject | None, field: str) -> str | None:
    money = None if node is None else optional_object(node, field)
    return None if money is None else required_str(money, "currencyCode")


def _price(node: JsonObject, field: str) -> Decimal | None:
    """A nullable ``Money`` scalar: a decimal string in the shop currency."""
    value = selected_value(node, field)
    return None if value is None else parse_decimal(value, field)


def _number(node: JsonObject, field: str) -> Decimal | None:
    value = selected_value(node, field)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ContractError(f"Expected number or null: {field}")
    try:
        return round(Decimal(str(value)), DECIMAL_SCALE)
    except InvalidOperation:
        raise ContractError(f"Invalid number: {field}") from None


def _tags(keys: Row, node: JsonObject) -> list[Row]:
    tags = as_list(node.get("tags"), "tags")
    if not all(isinstance(tag, str) for tag in tags):
        raise ContractError("Expected string tags")
    return [
        {**keys, "position": index, "tag": str(tag)} for index, tag in enumerate(tags)
    ]


def _metafields(keys: Row, node: JsonObject) -> list[Row]:
    return [
        {
            **keys,
            "metafield_id": gid(item.get("id"), "Metafield", "metafield.id"),
            "namespace": required_str(item, "namespace"),
            "key": required_str(item, "key"),
            "type": required_str(item, "type"),
            "value": optional_str(item, "value"),
            "created_at": optional_instant(item, "createdAt"),
            "updated_at": optional_instant(item, "updatedAt"),
        }
        for item in objects(node.get("metafields"), "metafields")
        if metafield_is_collected(required_str(item, "namespace"))
    ]


def _publications(keys: Row, node: JsonObject) -> list[Row]:
    name = "resourcePublicationsV2"
    return [
        {
            **keys,
            "publication_id": gid(
                as_object(item.get("publication"), "publication").get("id"),
                "Publication",
                "publication.id",
            ),
            "is_published": required_bool(item, "isPublished"),
            "published_at": optional_instant(item, "publishDate"),
        }
        for item in objects(node.get(name), name)
    ]


def _option_values(keys: Row, node: JsonObject) -> list[Row]:
    return [
        {
            **keys,
            "option_id": gid(option.get("id"), "ProductOption", "option.id"),
            "option_name": required_str(option, "name"),
            "option_position": required_int(option, "position"),
            "option_value_id": gid(
                value.get("id"), "ProductOptionValue", "optionValue.id"
            ),
            "option_value": required_str(value, "name"),
            "position": index,
            "has_variants": optional_bool(value, "hasVariants"),
        }
        for option in objects(node.get("options"), "options")
        for index, value in enumerate(
            objects(option.get("optionValues"), "optionValues")
        )
    ]


def _media(keys: Row, node: JsonObject) -> list[Row]:
    rows: list[Row] = []
    for index, item in enumerate(objects(node.get("media"), "media")):
        preview = optional_object(item, "preview")
        thumbnail = None if preview is None else optional_object(preview, "image")
        image = optional_object(item, "image") if "image" in item else None
        source = None if image is None else optional_str(image, "url")
        for name in ("videoSource", "modelSource"):
            if name in item and (original := optional_object(item, name)) is not None:
                source = optional_str(original, "url")
        if "originUrl" in item:
            source = optional_str(item, "originUrl")
        sized = image or thumbnail
        rows.append(
            {
                **keys,
                "media_id": required_str(item, "id"),
                "position": index,
                "media_content_type": required_str(item, "mediaContentType"),
                "status": optional_str(item, "status"),
                "alt_text": optional_str(item, "alt"),
                "source_url": source,
                "preview_image_url": (
                    None if thumbnail is None else optional_str(thumbnail, "url")
                ),
                "width": None if sized is None else optional_int(sized, "width"),
                "height": None if sized is None else optional_int(sized, "height"),
            }
        )
    return rows


def _variant(keys: Row, node: JsonObject) -> Row:
    variant_keys: Row = {
        **keys,
        "variant_id": gid(node.get("id"), "ProductVariant", "variant.id"),
    }
    measurement = optional_object(node, "unitPriceMeasurement")
    media = objects(as_object(node.get("media"), "media").get("nodes"), "media")
    item = as_object(node.get("inventoryItem"), "inventoryItem")
    return {
        **variant_keys,
        "legacy_id": required_str(node, "legacyResourceId"),
        "title": required_str(node, "title"),
        "display_name": optional_str(node, "displayName"),
        "sku": optional_str(node, "sku"),
        "barcode": optional_str(node, "barcode"),
        "position": required_int(node, "position"),
        "price_amount": parse_decimal(node.get("price"), "price"),
        "compare_at_price_amount": _price(node, "compareAtPrice"),
        "is_taxable": optional_bool(node, "taxable"),
        "inventory_item_id": gid(item.get("id"), "InventoryItem", "inventoryItem.id"),
        "inventory_policy": optional_str(node, "inventoryPolicy"),
        "inventory_quantity": optional_int(node, "inventoryQuantity"),
        "sellable_online_quantity": optional_int(node, "sellableOnlineQuantity"),
        "is_available_for_sale": optional_bool(node, "availableForSale"),
        "requires_components": optional_bool(node, "requiresComponents"),
        "shows_unit_price": optional_bool(node, "showUnitPrice"),
        "unit_price_amount": _amount(node, "unitPrice"),
        "unit_price_currency_code": _currency(node, "unitPrice"),
        "unit_price_measured_type": (
            None if measurement is None else optional_str(measurement, "measuredType")
        ),
        "unit_price_quantity_value": (
            None if measurement is None else _number(measurement, "quantityValue")
        ),
        "unit_price_quantity_unit": (
            None if measurement is None else optional_str(measurement, "quantityUnit")
        ),
        "unit_price_reference_value": (
            None if measurement is None else optional_int(measurement, "referenceValue")
        ),
        "unit_price_reference_unit": (
            None if measurement is None else optional_str(measurement, "referenceUnit")
        ),
        "media_id": required_str(media[0], "id") if media else None,
        "created_at": required_instant(node, "createdAt"),
        "updated_at": required_instant(node, "updatedAt"),
        "selected_options": [
            {
                **variant_keys,
                "position": index,
                "option_name": required_str(option, "name"),
                "option_value": required_str(option, "value"),
                "option_value_id": gid(
                    as_object(option.get("optionValue"), "optionValue").get("id"),
                    "ProductOptionValue",
                    "optionValue.id",
                ),
            }
            for index, option in enumerate(
                objects(node.get("selectedOptions"), "selectedOptions")
            )
        ],
        "metafields": _metafields(variant_keys, node),
    }


def _seo(node: JsonObject) -> Row:
    seo = optional_object(node, "seo")
    return {
        "seo_title": None if seo is None else optional_str(seo, "title"),
        "seo_description": None if seo is None else optional_str(seo, "description"),
    }


def parse_product(shop_id: str, node: JsonObject) -> Row:
    """One product version with its children."""
    updated_at = required_instant(node, "updatedAt")
    keys: Row = {
        "shop_id": shop_id,
        "product_id": gid(node.get("id"), "Product", "product.id"),
        "product_updated_at": updated_at,
    }
    category = optional_object(node, "category")
    prices = optional_object(node, "priceRangeV2")
    compare = optional_object(node, "compareAtPriceRange")
    featured = optional_object(node, "featuredMedia")
    return {
        "shop_id": shop_id,
        "product_id": keys["product_id"],
        "updated_at": updated_at,
        "legacy_id": required_str(node, "legacyResourceId"),
        "title": required_str(node, "title"),
        "handle": required_str(node, "handle"),
        "description_html": optional_str(node, "descriptionHtml"),
        "vendor": optional_str(node, "vendor"),
        "product_type": optional_str(node, "productType"),
        "status": required_str(node, "status"),
        "created_at": required_instant(node, "createdAt"),
        "published_at": optional_instant(node, "publishedAt"),
        "template_suffix": optional_str(node, "templateSuffix"),
        "gift_card_template_suffix": optional_str(node, "giftCardTemplateSuffix"),
        "is_gift_card": optional_bool(node, "isGiftCard"),
        "has_only_default_variant": optional_bool(node, "hasOnlyDefaultVariant"),
        "has_out_of_stock_variants": optional_bool(node, "hasOutOfStockVariants"),
        "has_variants_requiring_components": optional_bool(
            node, "hasVariantsThatRequiresComponents"
        ),
        "requires_selling_plan": optional_bool(node, "requiresSellingPlan"),
        "tracks_inventory": optional_bool(node, "tracksInventory"),
        "total_inventory": optional_int(node, "totalInventory"),
        "variant_count": _count(node, "variantsCount"),
        "media_count": _count(node, "mediaCount"),
        "online_store_url": optional_str(node, "onlineStoreUrl"),
        "online_store_preview_url": optional_str(node, "onlineStorePreviewUrl"),
        **_seo(node),
        "category_id": None if category is None else required_str(category, "id"),
        "category_name": None if category is None else optional_str(category, "name"),
        "category_full_name": (
            None if category is None else optional_str(category, "fullName")
        ),
        "min_variant_price_amount": _amount(prices, "minVariantPrice"),
        "max_variant_price_amount": _amount(prices, "maxVariantPrice"),
        "price_currency_code": _currency(prices, "minVariantPrice"),
        "min_variant_compare_at_price_amount": _amount(
            compare, "minVariantCompareAtPrice"
        ),
        "max_variant_compare_at_price_amount": _amount(
            compare, "maxVariantCompareAtPrice"
        ),
        "compare_at_price_currency_code": _currency(
            compare, "minVariantCompareAtPrice"
        ),
        "combined_listing_role": optional_str(node, "combinedListingRole"),
        "featured_media_id": None if featured is None else required_str(featured, "id"),
        "tags": _tags(keys, node),
        "option_values": _option_values(keys, node),
        "media": _media(keys, node),
        "metafields": _metafields(keys, node),
        "publications": _publications(keys, node),
        "variants": [
            _variant(keys, variant)
            for variant in objects(node.get("variants"), "variants")
        ],
    }


def _rules(keys: Row, rule_set: JsonObject | None) -> list[Row]:
    if rule_set is None:
        return []
    rows: list[Row] = []
    for index, rule in enumerate(objects(rule_set.get("rules"), "rules")):
        condition = optional_object(rule, "conditionObject")
        rows.append(
            {
                **keys,
                "position": index,
                "rule_column": required_str(rule, "column"),
                "relation": required_str(rule, "relation"),
                # A rule such as IS_SET compares with nothing.
                "condition": optional_str(rule, "condition") or "",
                "metafield_definition_id": (
                    optional_ref(
                        condition, "metafieldDefinition", "MetafieldDefinition"
                    )
                    if condition is not None and "metafieldDefinition" in condition
                    else None
                ),
            }
        )
    return rows


def parse_collection(shop_id: str, node: JsonObject) -> Row:
    """One collection version with its children."""
    updated_at = required_instant(node, "updatedAt")
    keys: Row = {
        "shop_id": shop_id,
        "collection_id": gid(node.get("id"), "Collection", "collection.id"),
        "collection_updated_at": updated_at,
    }
    image = optional_object(node, "image")
    rule_set = optional_object(node, "ruleSet")
    return {
        "shop_id": shop_id,
        "collection_id": keys["collection_id"],
        "updated_at": updated_at,
        "legacy_id": required_str(node, "legacyResourceId"),
        "title": required_str(node, "title"),
        "handle": required_str(node, "handle"),
        "description_html": optional_str(node, "descriptionHtml"),
        "sort_order": optional_str(node, "sortOrder"),
        "template_suffix": optional_str(node, "templateSuffix"),
        **_seo(node),
        "image_url": None if image is None else optional_str(image, "url"),
        "image_alt_text": None if image is None else optional_str(image, "altText"),
        "is_smart": rule_set is not None,
        "are_rules_disjunctive": (
            None
            if rule_set is None
            else optional_bool(rule_set, "appliedDisjunctively")
        ),
        "product_count": _count(node, "productsCount"),
        "created_at": optional_instant(node, "createdAt"),
        "rules": _rules(keys, rule_set),
        "metafields": _metafields(keys, node),
        "products": [
            {
                **keys,
                "product_id": gid(product.get("id"), "Product", "product.id"),
                "position": index,
            }
            for index, product in enumerate(objects(node.get("products"), "products"))
        ],
        "publications": _publications(keys, node),
    }


def parse_publication(
    shop_id: str, batch_id: str, node: JsonObject, observed_at: datetime
) -> tuple[Row, list[Row]]:
    """One publication and its sales channels, as seen by one sweep."""
    keys: Row = {
        "shop_id": shop_id,
        "batch_id": batch_id,
        "publication_id": gid(node.get("id"), "Publication", "publication.id"),
    }
    catalog = optional_object(node, "catalog")
    channels: list[Row] = []
    connection = as_object(node.get("channels"), "channels")
    for channel in objects(connection.get("nodes"), "channels"):
        app = optional_object(channel, "app")
        channels.append(
            {
                **keys,
                "channel_id": gid(channel.get("id"), "Channel", "channel.id"),
                "name": optional_str(channel, "name"),
                "handle": optional_str(channel, "handle"),
                "app_id": None if app is None else required_str(app, "id"),
                "app_title": None if app is None else optional_str(app, "title"),
            }
        )
    row: Row = {
        **keys,
        "name": required_str(node, "name"),
        "is_auto_publish": optional_bool(node, "autoPublish"),
        "supports_future_publishing": optional_bool(node, "supportsFuturePublishing"),
        "catalog_id": None if catalog is None else required_str(catalog, "id"),
        "catalog_type": None
        if catalog is None
        else required_str(catalog, "__typename"),
        "catalog_title": None if catalog is None else optional_str(catalog, "title"),
        "catalog_status": None if catalog is None else optional_str(catalog, "status"),
        "observed_at": observed_at,
    }
    return row, channels
