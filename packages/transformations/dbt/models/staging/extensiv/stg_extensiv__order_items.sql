-- Every enabled Extensiv account (ADR 0067); keys are unique per connection.
with items as (
    {{ union_connections('extensiv', 'orders__items') }}
),

orders as (
    {{ union_connections('extensiv', 'orders') }}
)

select
    items.connection,
    items.read_only__order_item_id as order_item_id,
    orders.read_only__order_id as order_id,
    items._dlt_list_idx as item_index,
    items.external_id,
    items.item_identifier__id as item_id,
    items.item_identifier__sku as sku,
    items.read_only__unit_identifier__name as unit,
    items.qty as quantity,
    items.allocated_primary_qty as allocated_primary_quantity,
    items.read_only__original_primary_qty as original_quantity,
    items.secondary_qty as secondary_quantity,
    items.read_only__fully_allocated as is_fully_allocated,
    items.is_insert,
    items.fulfill_inv_sale_price as invoice_sale_price,
    items.weight_imperial as weight_lb,
    items.weight_metric as weight_kg,
    coalesce(items.qualifier, '') as qualifier
from items
inner join orders
    on
        items.connection = orders.connection
        and items._dlt_parent_id = orders._dlt_id
