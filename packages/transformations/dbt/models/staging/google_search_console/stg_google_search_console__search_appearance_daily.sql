with source as (
    select *
    from {{ source('google_search_console', 'search_appearance_daily') }}
)

select
    source.site_url,
    source.search_appearance,
    cast(source.date as date) as report_date,
    cast(source.clicks as bigint) as clicks,
    cast(source.impressions as bigint) as impressions,
    cast(source.ctr as decimal(38, 9)) as click_through_rate,
    cast(source.position as decimal(38, 9)) as average_position
from source
