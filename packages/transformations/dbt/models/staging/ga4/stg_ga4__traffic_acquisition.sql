with source as (
    select * from {{ source('ga4', 'traffic_acquisition') }}
)

select
    source.session_source,
    source.session_medium,
    source.session_campaign_name,
    source.session_default_channel_group,
    cast(source.date as date) as report_date,
    cast(source.sessions as bigint) as sessions,
    cast(source.engaged_sessions as bigint) as engaged_sessions,
    cast(source.total_users as bigint) as total_users,
    cast(source.new_users as bigint) as new_users,
    cast(source.screen_page_views as bigint) as screen_page_views,
    cast(source.key_events as decimal(38, 9)) as key_events,
    cast(source.ecommerce_purchases as bigint) as ecommerce_purchases,
    cast(source.purchase_revenue as decimal(38, 9))
        as purchase_revenue_amount,
    cast(source.user_engagement_seconds as decimal(38, 9))
        as user_engagement_seconds
from source
