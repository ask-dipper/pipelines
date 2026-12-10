-- Every enabled Extensiv account (ADR 0067); keys are unique per connection.
-- Each load replaces the stock in full, so this is the stock when last read.
with source as (
    {{ union_connections('extensiv', 'stock') }}
)

select
    connection,
    facility_id,
    item_identifier__id as item_id,
    item_identifier__sku as sku,
    total_received as total_received_quantity,
    on_hand as on_hand_quantity,
    allocated as allocated_quantity,
    on_hold as on_hold_quantity,
    available as available_quantity,
    coalesce(qualifier, '') as qualifier
from source
