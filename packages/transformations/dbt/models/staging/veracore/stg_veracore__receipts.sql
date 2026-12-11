-- Every enabled VeraCore system (ADR 0067). A report's values are text.
with source as (
    {{ union_connections('veracore', 'receipts') }}
)

select
    source.connection,
    -- The report gives no row ID, so dlt's row ID stands in for one.
    source._dlt_id as receipt_id,
    source.product_id,
    source.product_description,
    source.product_owner_id,
    source.product_version_id,
    source.transaction_warehouse_description as warehouse_name,
    source.transaction_date_time as received_at_text,
    source.transaction_type_description as transaction_type,
    source.transaction_details,
    {{ veracore_report_number('source.transaction_quantity') }}
        as quantity_received
from source
