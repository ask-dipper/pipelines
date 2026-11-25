with history as (
    select * from {{ source('shopify_inventory_history', 'inventory_history') }}
)

select
    shop_id,
    day,
    shop_time_zone,
    {{ utc_timestamp('day_start') }} as day_started_at,
    {{ utc_timestamp('day_end') }} as day_ended_at,
    is_day_closed,
    inventory_item_id,
    location_id,
    cast(starting_units as bigint) as starting_units,
    cast(ending_units as bigint) as ending_units
from history
