with records as (
    select * from {{ source('shopify_inventory', 'inventory_levels') }}
),

-- A later load may have refreshed only other tables in this dataset.
loads as (
    select
        load_id,
        max(inserted_at) as inserted_at
    from {{ source('shopify_inventory', '_dlt_loads') }}
    where status = 0
    group by load_id
)

select
    records.shop_id,
    records.inventory_level_id,
    {{ utc_timestamp('loads.inserted_at') }} as snapshot_at,
    {{ utc_timestamp('records.updated_at') }} as updated_at,
    records.inventory_item_id,
    records.location_id,
    records.is_active,
    {{ utc_timestamp('records.created_at') }} as created_at,
    cast(records.available_quantity as bigint) as available_quantity,
    {{ utc_timestamp('records.available_updated_at') }} as available_updated_at,
    cast(records.committed_quantity as bigint) as committed_quantity,
    {{ utc_timestamp('records.committed_updated_at') }} as committed_updated_at,
    cast(records.damaged_quantity as bigint) as damaged_quantity,
    {{ utc_timestamp('records.damaged_updated_at') }} as damaged_updated_at,
    cast(records.incoming_quantity as bigint) as incoming_quantity,
    {{ utc_timestamp('records.incoming_updated_at') }} as incoming_updated_at,
    cast(records.on_hand_quantity as bigint) as on_hand_quantity,
    {{ utc_timestamp('records.on_hand_updated_at') }} as on_hand_updated_at,
    cast(
        records.quality_control_quantity as bigint
    ) as quality_control_quantity,
    {{ utc_timestamp('records.quality_control_updated_at') }}
        as quality_control_updated_at,
    cast(records.reserved_quantity as bigint) as reserved_quantity,
    {{ utc_timestamp('records.reserved_updated_at') }} as reserved_updated_at,
    cast(records.safety_stock_quantity as bigint) as safety_stock_quantity,
    {{ utc_timestamp('records.safety_stock_updated_at') }}
        as safety_stock_updated_at
from records
left join loads on records._dlt_load_id = loads.load_id
