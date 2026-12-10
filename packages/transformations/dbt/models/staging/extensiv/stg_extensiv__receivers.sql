-- Every enabled Extensiv account (ADR 0067); keys are unique per connection.
-- The loader converts Extensiv's facility-local times to UTC.
with source as (
    {{ union_connections('extensiv', 'receivers') }}
)

select
    connection,
    read_only__receiver_id as receiver_id,
    reference_num as reference_number,
    po_num as purchase_order,
    read_only__customer_identifier__id as customer_id,
    read_only__facility_identifier__id as facility_id,
    read_only__facility_identifier__name as facility_name,
    case read_only__status
        when 0 then 'open'
        when 1 then 'closed'
        when 2 then 'canceled'
    end as receiver_status,
    read_only__receiver_type as receiver_type,
    carrier,
    bill_of_lading,
    trailer_number,
    seal_number,
    {{ utc_timestamp('read_only__creation_date') }} as created_at,
    {{ utc_timestamp('read_only__last_modified_date') }} as modified_at,
    {{ utc_timestamp('expected_date') }} as expected_at,
    {{ utc_timestamp('arrival_date') }} as arrived_at
from source
