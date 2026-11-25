with records as (
    select * from {{ source('shopify_inventory', 'inventory_shipments') }}
)

select
    records.shop_id,
    records.inventory_shipment_id,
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
    {{ utc_timestamp('records.tracking_arrives_at') }} as tracking_arrives_at
from records
