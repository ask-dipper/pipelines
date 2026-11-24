with records as (
    select * from {{ source('shopify_inventory', 'inventory_levels') }}
),

observations as (
    select *
    from {{ source('shopify_inventory', 'inventory_level_observations') }}
),

sweeps as (
    select
        shop_id,
        max(observed_started_at) as swept_at
    from {{ source('shopify_inventory', 'inventory_batch_evidence') }}
    where
        entity = 'inventoryLevels'
        and is_full_sweep
        and completeness = 'complete'
    group by shop_id
)

select
    records.shop_id,
    records.inventory_level_id,
    {{ utc_timestamp('records.updated_at') }} as updated_at,
    {{ utc_timestamp('records.shopify_updated_at') }} as shopify_updated_at,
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
        as safety_stock_updated_at,
    records._batch_id as source_batch_id,
    {{ utc_timestamp('records._observed_at') }} as source_observed_at,
    records._extraction_kind as source_extraction_kind,
    records.content_hash,
    records._query_version as source_query_version,
    cast(records._extraction_revision as bigint) as source_extraction_revision,
    records._api_version as source_api_version,
    {{ utc_timestamp('observations._observed_at') }}
        as source_last_observed_at
from records
inner join observations
    on
        records.shop_id = observations.shop_id
        and records.inventory_level_id = observations.inventory_level_id
        and records.updated_at = observations.updated_at
left join sweeps
    on records.shop_id = sweeps.shop_id
-- A record the latest complete full sweep did not read is one Shopify no
-- longer has.
where
    sweeps.swept_at is null
    or observations._observed_at >= sweeps.swept_at
