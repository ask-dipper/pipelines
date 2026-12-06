-- Every enabled VeraCore system (ADR 0067); keys are unique per connection.
with source as (
    {{ union_connections('veracore', 'packages') }}
)

select
    source.connection,
    -- VeraCore sends no package ID, so dlt's row ID stands in for one.
    source._dlt_id as package_id,
    source.pick_slip_id,
    source.order__order_id as order_id,
    source.order__reference_number as reference_number,
    source.store_id,
    source.shipping__ship_from__warehouse_system_id as warehouse_system_id,
    {{ utc_timestamp_from_text('source.shipping__utc_recorded_as_shipped') }}
        as recorded_as_shipped_at,
    {{ utc_timestamp_from_text('source.shipping__utc_shipped_date_time') }}
        as shipped_at,
    source.shipping__freight_carrier as carrier,
    source.shipping__freight_service as carrier_service,
    source.shipping__freight_code as carrier_code,
    source.shipping__tracking_number as tracking_number,
    source.shipping__ship_to__city as ship_to_city,
    source.shipping__ship_to__state as ship_to_state,
    source.shipping__ship_to__postal_code as ship_to_postal_code,
    source.shipping__ship_to__country as ship_to_country,
    source.shipping__freight__actual_freight as actual_freight_amount,
    source.shipping__freight__published_freight as published_freight_amount,
    source.shipping__freight__marked_up_freight as marked_up_freight_amount,
    source.packing__package_type as package_type,
    source.packing__package_weight as package_weight,
    source.packing__weight_type as package_weight_unit
from source
-- A voided package never shipped; raw keeps it.
where coalesce(lower(source.void_indicator), '0') not in ('1', 'true')
