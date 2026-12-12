with headers as (
    select * from {{ source('loop_returns', 'returns') }}
),

lines as (
    select * from {{ source('loop_returns', 'returns__exchange_lines') }}
)

select
    headers.shop_id,
    headers.return_id,
    headers.currency as currency_code,
    lines.exchange_id,
    lines.product_id,
    lines.variant_id,
    lines.sku,
    lines.type as exchange_type,
    lines.title,
    lines.price as price_amount,
    lines.discount as discount_amount,
    lines.tax as tax_amount,
    lines.total as total_amount,
    'gid://shopify/Order/' || headers.shopify_order_id as order_id
from lines
inner join headers on lines._dlt_parent_id = headers._dlt_id
