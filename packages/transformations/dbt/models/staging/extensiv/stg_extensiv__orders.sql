-- Every enabled Extensiv account (ADR 0067); keys are unique per connection.
-- The loader converts Extensiv's facility-local times to UTC.
with source as (
    {{ union_connections('extensiv', 'orders') }}
)

select
    connection,
    read_only__order_id as order_id,
    reference_num as reference_number,
    invoice_number,
    external_id,
    po_num as purchase_order,
    billing_code,
    read_only__customer_identifier__id as customer_id,
    read_only__facility_identifier__id as facility_id,
    read_only__facility_identifier__name as facility_name,
    case read_only__status
        when 0 then 'open'
        when 1 then 'closed'
        when 2 then 'canceled'
    end as order_status,
    read_only__is_closed as is_closed,
    read_only__fully_allocated as is_fully_allocated,
    {{ utc_timestamp('read_only__creation_date') }} as created_at,
    {{ utc_timestamp('read_only__last_modified_date') }} as modified_at,
    {{ utc_timestamp('read_only__pick_done_date') }} as picked_at,
    {{ utc_timestamp('read_only__pack_done_date') }} as packed_at,
    {{ utc_timestamp('read_only__process_date') }} as processed_at,
    {{ utc_timestamp('earliest_ship_date') }} as earliest_ship_at,
    {{ utc_timestamp('ship_cancel_date') }} as ship_cancel_at,
    routing_info__carrier as carrier,
    routing_info__mode as carrier_service,
    routing_info__scac_code as carrier_scac_code,
    routing_info__tracking_number as tracking_number,
    ship_to__city as ship_to_city,
    ship_to__state as ship_to_state,
    ship_to__zip as ship_to_postal_code,
    ship_to__country as ship_to_country,
    num_units1 as units,
    total_weight,
    total_volume,
    fulfill_inv_info__fulfill_inv_shipping_and_handling
        as invoice_shipping_and_handling,
    fulfill_inv_info__fulfill_inv_tax as invoice_tax,
    fulfill_inv_info__fulfill_inv_discount_amount as invoice_discount
from source
