-- Every enabled VeraCore system (ADR 0067). A report's values are text.
with source as (
    {{ union_connections('veracore', 'backorders_detail') }}
)

select
    source.connection,
    -- The report gives no row ID, so dlt's row ID stands in for one.
    source._dlt_id as backorder_id,
    source.order_id,
    source.reference_number,
    source.purchase_order,
    source.product_id,
    source.product_description,
    source.current_warehouse_id,
    source.initial_warehouse_id,
    source.stream as order_processing_stream,
    source.order_date as order_date_text,
    source.requested_service,
    source.ship_to_city,
    source.ship_to_state,
    source.ship_to_postal_code,
    source.ship_to_country,
    {{ veracore_report_number('source.quantity_ordered') }} as quantity_ordered,
    {{ veracore_report_number('source.quantity_reserved') }}
        as quantity_reserved,
    {{ veracore_report_number('source.quantity_marked') }} as quantity_marked,
    {{ veracore_report_number('source.quantity_shipped') }} as quantity_shipped,
    {{ veracore_report_number('source.quantity_canceled') }}
        as quantity_canceled,
    {{ veracore_report_number('source.quantity_backordered') }}
        as quantity_backordered
from source
