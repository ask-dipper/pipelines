with records as (
    select * from {{ source('shopify_inventory', 'inventory_shipments') }}
),

observations as (
    select *
    from {{ source('shopify_inventory', 'inventory_shipment_observations') }}
),

sweeps as (
    select
        shop_id,
        max(observed_started_at) as swept_at
    from {{ source('shopify_inventory', 'inventory_batch_evidence') }}
    where
        entity = 'inventoryShipments'
        and is_full_sweep
        and completeness = 'complete'
    group by shop_id
)

select
    records.shop_id,
    records.inventory_shipment_id,
    {{ utc_timestamp('records.updated_at') }} as updated_at,
    records.name,
    records.barcode,
    records.status,
    {{ utc_timestamp('records.created_at') }} as created_at,
    {{ utc_timestamp('records.shipped_at') }} as shipped_at,
    {{ utc_timestamp('records.received_at') }} as received_at,
    cast(records.line_item_total_quantity as bigint)
        as line_item_total_quantity,
    cast(records.total_accepted_quantity as bigint) as total_accepted_quantity,
    cast(records.total_canceled_quantity as bigint) as total_canceled_quantity,
    cast(records.total_received_quantity as bigint) as total_received_quantity,
    cast(records.total_rejected_quantity as bigint) as total_rejected_quantity,
    records.tracking_company,
    records.tracking_number,
    records.tracking_url,
    {{ utc_timestamp('records.tracking_arrives_at') }} as tracking_arrives_at,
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
        and records.inventory_shipment_id = observations.inventory_shipment_id
        and records.updated_at = observations.updated_at
left join sweeps
    on records.shop_id = sweeps.shop_id
-- A record the latest complete full sweep did not read is one Shopify no
-- longer has.
where
    sweeps.swept_at is null
    or observations._observed_at >= sweeps.swept_at
