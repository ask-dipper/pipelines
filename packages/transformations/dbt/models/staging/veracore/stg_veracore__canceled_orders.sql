with source as (
    select * from {{ source('veracore', 'canceled_orders') }}
)

select
    source.order_id,
    source.reference_number,
    source.purchase_order,
    cast(source.order_dates__utc_order_date as timestamp) as ordered_at,
    cast(source.order_dates__utc_complete_date as timestamp) as canceled_at,
    source.order_classification__order_processing_stream
        as order_processing_stream,
    source.order_classification__source as order_source,
    source.order_classification__source_type as order_source_type
from source
