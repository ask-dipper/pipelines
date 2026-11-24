with history as (
    select * from {{ source('shopify_inventory_history', 'inventory_history') }}
),

days as (
    select *
    from {{ source(
        'shopify_inventory_history', 'inventory_history_report_days'
    ) }}
)

select
    history.shop_id,
    history.day,
    history.inventory_item_id,
    history.location_id,
    cast(history.starting_units as bigint) as starting_units,
    cast(history.ending_units as bigint) as ending_units,
    history._run_id as source_run_id,
    {{ utc_timestamp('history._observed_at') }} as source_observed_at,
    history._api_version as source_api_version,
    cast(history._extraction_revision as bigint) as source_extraction_revision,
    days.is_closed as is_day_closed
from history
left join days
    on
        history.shop_id = days.shop_id
        and history.day = days.day
