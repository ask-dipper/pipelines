-- Every enabled VeraCore system (ADR 0067); keys are unique per connection.
with source as (
    {{ union_connections('veracore', 'canceled_orders') }}
)

select
    source.connection,
    source.order_id,
    source.reference_number,
    source.purchase_order,
    {{ utc_timestamp_from_text('source.order_dates__utc_order_date') }}
        as ordered_at,
    {{ utc_timestamp_from_text('source.order_dates__utc_complete_date') }}
        as canceled_at,
    source.order_classification__order_processing_stream
        as order_processing_stream,
    source.order_classification__source as order_source,
    source.order_classification__source_type as order_source_type
from source
