-- Every enabled VeraCore system (ADR 0067); keys are unique per connection.
with source as (
    {{ union_connections('veracore', 'warehouse_orders') }}
),

canceled_orders as (
    {{ union_connections('veracore', 'canceled_orders') }}
),

-- VeraCore lists an order it cancels in full; its shipping orders stay.
canceled as (
    select
        connection,
        order_id,
        max({{ utc_timestamp_from_text('order_dates__utc_complete_date') }})
            as canceled_at
    from canceled_orders
    group by connection, order_id
)

select
    source.connection,
    source.warehouse_order_id,
    source.pick_slip_id,
    source.order__order_id as order_id,
    source.order__reference_number as reference_number,
    source.order__purchase_order as purchase_order,
    source.facility__id as warehouse_system_id,
    source.facility__name as warehouse_name,
    source.order__current_order_status as order_status_when_read,
    source.order__order_classification__order_processing_stream
        as order_processing_stream,
    source.order__order_classification__source as order_source,
    source.order__order_classification__source_type as order_source_type,
    canceled.canceled_at,
    {{ utc_timestamp_from_text('source.warehouse_order_utc_created_date') }}
        as created_at,
    {{ utc_timestamp_from_text('source.order__order_dates__utc_order_date') }}
        as ordered_at,
    {{ utc_timestamp_from_text('source.order__order_dates__utc_upload_date') }}
        as uploaded_at,
    {{ utc_timestamp_from_text('source.order__order_dates__utc_release_date') }}
        as released_at,
    lower(source.drop_ship__indicator) in ('1', 'true') as is_drop_ship,
    lower(source.order__order_classification__rush_order) in ('1', 'true')
        as is_rush_order,
    canceled.order_id is not null as is_canceled
from source
left join canceled
    on
        source.connection = canceled.connection
        and source.order__order_id = canceled.order_id
