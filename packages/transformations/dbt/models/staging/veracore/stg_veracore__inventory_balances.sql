-- Every enabled VeraCore system (ADR 0067). A report's values are text.
with source as (
    {{ union_connections('veracore', 'inventory_balances') }}
)

select
    source.connection,
    -- The report gives no row ID, so dlt's row ID stands in for one.
    source._dlt_id as inventory_balance_id,
    -- One copy per day; filter to the latest day for the stock as last read.
    source._snapshot_date as snapshot_date,
    source.product_id,
    source.product_description,
    source.product_owner_id,
    source.product_owner_description as product_owner_name,
    source.product_warehouse_id as warehouse_id,
    source.warehouse_description as warehouse_name,
    source.product_version_id,
    source.product_version_status,
    source.product_version_date as product_version_date_text,
    source.product_version_start_date as product_version_start_date_text,
    source.product_version_end_date as product_version_end_date_text,
    {{ veracore_report_number('source.product_version_on_hand_quantity') }}
        as on_hand_quantity,
    {{ veracore_report_number('source.product_version_marked_quantity') }}
        as marked_quantity,
    {{ veracore_report_number('source.product_version_unavailable_quantity') }}
        as unavailable_quantity,
    {{ veracore_report_number('source.product_version_available_quantity') }}
        as available_quantity,
    {{ veracore_report_number('source.product_reserved_quantity') }}
        as product_reserved_quantity,
    {{ veracore_report_number('source.warehouse_reorder_point') }}
        as warehouse_reorder_point,
    {{ veracore_report_number('source.warehouse_reorder_amount') }}
        as warehouse_reorder_amount
from source
