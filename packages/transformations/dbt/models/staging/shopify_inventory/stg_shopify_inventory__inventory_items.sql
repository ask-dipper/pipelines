with records as (
    select * from {{ source('shopify_inventory', 'inventory_items') }}
)

select
    records.shop_id,
    records.inventory_item_id,
    {{ utc_timestamp('records.updated_at') }} as updated_at,
    records.legacy_id,
    records.variant_id,
    records.sku,
    records.tracked,
    records.requires_shipping,
    records.unit_cost_amount,
    records.unit_cost_currency_code,
    records.country_code_of_origin,
    records.province_code_of_origin,
    records.harmonized_system_code,
    records.weight_value,
    records.weight_unit,
    {{ utc_timestamp('records.created_at') }} as created_at
from records
