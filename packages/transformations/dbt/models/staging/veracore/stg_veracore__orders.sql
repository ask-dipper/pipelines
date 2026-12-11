-- Every enabled VeraCore system (ADR 0067); keys are unique per connection.
with source as (
    {{ union_connections('veracore', 'orders') }}
)

select
    source.connection,
    source.id as order_id,
    source.reference_number,
    source.purchase_order,
    source.current_order_status as order_status_when_read,
    source.order_classification__customer_code as customer_code,
    source.order_classification__store as store,
    source.order_classification__order_entry_view as order_entry_view,
    source.order_classification__order_processing_stream
        as order_processing_stream,
    source.order_classification__campaign_id as campaign_id,
    source.order_classification__source_type as order_source_type,
    source.order_classification__source as order_source,
    source.order_classification__source_detail as order_source_detail,
    {{ utc_timestamp_from_text('source.order_dates__utc_order_date') }}
        as ordered_at,
    {{ utc_timestamp_from_text('source.order_dates__server_date_captured') }}
        as captured_at_server_time,
    source.order_dates__needed_by_date as needed_by_date_text,
    lower(source.order_classification__rush_order) in ('1', 'true')
        as is_rush_order,
    source.current_order_status = 'Unprocessed' as is_unprocessed
from source
