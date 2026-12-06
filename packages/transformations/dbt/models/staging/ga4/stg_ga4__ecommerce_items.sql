with source as (
    select * from {{ source('ga4', 'ecommerce_items') }}
)

select
    source.item_id,
    source.item_name,
    source.item_brand,
    source.item_category,
    cast(source.date as date) as report_date,
    cast(source.items_viewed as bigint) as items_viewed,
    cast(source.items_added_to_cart as bigint) as items_added_to_cart,
    cast(source.items_purchased as bigint) as items_purchased,
    cast(source.item_revenue as decimal(38, 9)) as item_revenue_amount
from source
