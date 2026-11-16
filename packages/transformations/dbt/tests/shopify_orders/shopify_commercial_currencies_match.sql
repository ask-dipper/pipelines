{{ config(meta={'dagster': {'ref': {'name': 'stg_shopify_orders__orders'}}}) }}

-- depends_on: {{ ref('stg_shopify_orders__orders') }}
{{ config(tags=['shopify_commercial_cross_model']) }}
-- Check raw children, which hold the per-amount currency codes.
-- Every commercial child money amount uses the currency of its order: shop
-- money in the order's shop currency and presentment money in its presentment
-- currency. A child whose order is missing fails, because its currency is unknown.
-- Discount application values are excluded; their currency is not an order currency claim.
{% set children = [
    ('agreement_sales', 'orders__agreements__sales', [
        'additional_fee_price', 'total_amount', 'total_tax_amount',
        'total_discount_amount_before_taxes',
        'total_discount_amount_after_taxes']),
    ('agreement_sale_taxes', 'orders__agreements__sales__taxes',
        ['amount', 'price']),
    ('refund_lines', 'orders__refunds__lines', ['subtotal', 'total_tax']),
    ('refund_adjustments', 'orders__refunds__adjustments',
        ['amount', 'tax_amount']),
    ('refund_shipping_lines', 'orders__refunds__shipping_lines',
        ['subtotal_amount', 'tax_amount']),
    ('refund_duties', 'orders__refunds__duties', ['amount']),
    ('shipping_lines', 'orders__shipping_lines',
        ['original_price', 'discounted_price', 'current_discounted_price']),
    ('line_discount_allocations', 'orders__lines__discount_allocations',
        ['allocated_amount']),
    ('shipping_line_discount_allocations',
        'orders__shipping_lines__discount_allocations', ['allocated_amount']),
    ('line_tax_lines', 'orders__lines__tax_lines', ['price']),
    ('shipping_line_tax_lines', 'orders__shipping_lines__tax_lines', ['price']),
] %}
{% set pairs = [('shop', 'currency_code'),
    ('presentment', 'presentment_currency_code')] %}

with orders as (
    select
        shop_id,
        order_id,
        currency_code,
        presentment_currency_code
    from {{ source('shopify_orders', 'orders') }}
)
{% for entity, table, money in children %}
    {%- if not loop.first %}
union all
    {%- endif %}
select
    c.shop_id,
    c.order_id,
    'stg_shopify_orders__{{ entity }}' as model_name
from {{ source('shopify_orders', table) }} as c
left join orders as o
    on c.shop_id = o.shop_id and c.order_id = o.order_id
where
    o.order_id is null
    {%- for name in money %}{% for kind, code in pairs %}
    or (
        c.{{ name }}_{{ kind }}_amount is not null
        and c.{{ name }}_{{ kind }}_currency is distinct from o.{{ code }}
    )
    {%- endfor %}{% endfor %}
{% endfor %}
