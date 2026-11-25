with variants as (
    select * from {{ source('shopify_products', 'products__variants') }}
),

products as (
    select * from {{ source('shopify_products', 'products') }}
)

select
    variants.shop_id,
    variants.product_id,
    variants.variant_id,
    variants.legacy_id,
    variants.title,
    variants.display_name,
    variants.sku,
    variants.barcode,
    cast(variants.position as bigint) as variant_position,
    variants.price_amount,
    variants.compare_at_price_amount,
    variants.is_taxable,
    variants.inventory_item_id,
    variants.inventory_policy,
    variants.is_available_for_sale,
    variants.requires_components,
    variants.shows_unit_price,
    variants.unit_price_amount,
    variants.unit_price_currency_code,
    variants.unit_price_measured_type,
    variants.unit_price_quantity_value,
    variants.unit_price_quantity_unit,
    cast(
        variants.unit_price_reference_value as bigint
    ) as unit_price_reference_value,
    variants.unit_price_reference_unit,
    variants.media_id,
    {{ utc_timestamp('variants.created_at') }} as created_at,
    {{ utc_timestamp('variants.updated_at') }} as updated_at,
    products.price_currency_code
from variants
left join products
    on
        variants.shop_id = products.shop_id
        and variants.product_id = products.product_id
