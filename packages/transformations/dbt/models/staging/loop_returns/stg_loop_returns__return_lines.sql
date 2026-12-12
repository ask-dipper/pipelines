with headers as (
    select * from {{ source('loop_returns', 'returns') }}
),

lines as (
    select * from {{ source('loop_returns', 'returns__return_lines') }}
)

select
    headers.shop_id,
    headers.return_id,
    'gid://shopify/Order/' || headers.shopify_order_id as order_id,
    headers.currency as currency_code,
    lines.line_item_id,
    lines.product_id,
    lines.variant_id,
    lines.sku,
    lines.title,
    lines.price as price_amount,
    lines.discount as discount_amount,
    lines.tax as tax_amount,
    lines.refund as refund_amount,
    'gid://shopify/LineItem/' || lines.provider_line_item_id
        as shopify_line_item_id,
    {{ utc_timestamp('lines.returned_at') }} as returned_at,
    lines.exchange_variant,
    lines.return_reason,
    lines.parent_return_reason,
    lines.barcode
from lines
inner join headers on lines._dlt_parent_id = headers._dlt_id
