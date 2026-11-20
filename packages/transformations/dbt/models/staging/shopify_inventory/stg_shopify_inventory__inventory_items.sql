with records as (
    select * from {{ source('shopify_inventory', 'inventory_items') }}
),

observations as (
    select *
    from {{ source('shopify_inventory', 'inventory_item_observations') }}
),

sweeps as (
    select
        shop_id,
        max(observed_started_at) as swept_at
    from {{ source('shopify_inventory', 'inventory_batch_evidence') }}
    where
        entity = 'inventoryItems'
        and is_full_sweep
        and completeness = 'complete'
    group by shop_id
)

select
    records.shop_id,
    records.inventory_item_id,
    {{ utc_timestamp('records.updated_at') }} as updated_at,
    {{ utc_timestamp('records.shopify_updated_at') }} as shopify_updated_at,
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
    {{ utc_timestamp('records.created_at') }} as created_at,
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
        and records.inventory_item_id = observations.inventory_item_id
        and records.updated_at = observations.updated_at
left join sweeps
    on records.shop_id = sweeps.shop_id
-- A record the latest complete full sweep did not read is one Shopify no
-- longer has.
where
    sweeps.swept_at is null
    or observations._observed_at >= sweeps.swept_at
