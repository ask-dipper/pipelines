with records as (
    select * from {{ source('shopify_inventory', 'inventory_transfers') }}
),

observations as (
    select *
    from {{ source('shopify_inventory', 'inventory_transfer_observations') }}
),

sweeps as (
    select
        shop_id,
        max(observed_started_at) as swept_at
    from {{ source('shopify_inventory', 'inventory_batch_evidence') }}
    where
        entity = 'inventoryTransfers'
        and is_full_sweep
        and completeness = 'complete'
    group by shop_id
)

select
    records.shop_id,
    records.inventory_transfer_id,
    {{ utc_timestamp('records.updated_at') }} as updated_at,
    records.name,
    records.reference_name,
    records.status,
    records.note,
    records.has_timeline_comment,
    {{ utc_timestamp('records.created_at') }} as created_at,
    cast(records.total_quantity as bigint) as total_quantity,
    cast(records.received_quantity as bigint) as received_quantity,
    records.origin_name,
    records.origin_location_id,
    {{ utc_timestamp('records.origin_snapshotted_at') }}
        as origin_snapshotted_at,
    records.origin_address1,
    records.origin_address2,
    records.origin_city,
    records.origin_province,
    records.origin_province_code,
    records.origin_country,
    records.origin_country_code,
    records.origin_zip,
    records.origin_phone,
    records.origin_latitude,
    records.origin_longitude,
    records.destination_name,
    records.destination_location_id,
    {{ utc_timestamp('records.destination_snapshotted_at') }}
        as destination_snapshotted_at,
    records.destination_address1,
    records.destination_address2,
    records.destination_city,
    records.destination_province,
    records.destination_province_code,
    records.destination_country,
    records.destination_country_code,
    records.destination_zip,
    records.destination_phone,
    records.destination_latitude,
    records.destination_longitude,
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
        and records.inventory_transfer_id = observations.inventory_transfer_id
        and records.updated_at = observations.updated_at
left join sweeps
    on records.shop_id = sweeps.shop_id
-- A record the latest complete full sweep did not read is one Shopify no
-- longer has.
where
    sweeps.swept_at is null
    or observations._observed_at >= sweeps.swept_at
