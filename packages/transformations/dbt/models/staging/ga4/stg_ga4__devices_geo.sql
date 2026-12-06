with source as (
    select * from {{ source('ga4', 'devices_geo') }}
)

select
    source.device_category,
    source.country as country_name,
    cast(source.date as date) as report_date,
    cast(source.sessions as bigint) as sessions,
    cast(source.engaged_sessions as bigint) as engaged_sessions,
    cast(source.total_users as bigint) as total_users,
    cast(source.new_users as bigint) as new_users,
    cast(source.key_events as decimal(38, 9)) as key_events,
    cast(source.ecommerce_purchases as bigint) as ecommerce_purchases,
    cast(source.purchase_revenue as decimal(38, 9))
        as purchase_revenue_amount
from source
