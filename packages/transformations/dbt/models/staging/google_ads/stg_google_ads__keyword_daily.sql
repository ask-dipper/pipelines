with source as (
    select * from {{ source('google_ads', 'keyword_daily') }}
)

select
    source.customer_id,
    source.ad_group_id,
    source.criterion_id,
    source.keyword_text,
    source.match_type,
    cast(source.date as date) as report_date,
    cast(source.impressions as bigint) as impressions,
    cast(source.clicks as bigint) as clicks,
    {{ micros_amount('source.cost_micros') }} as cost_amount,
    cast(source.conversions as decimal(38, 9)) as conversions,
    cast(source.conversions_value as decimal(38, 9))
        as conversions_value_amount,
    cast(source.all_conversions as decimal(38, 9)) as all_conversions,
    cast(source.all_conversions_value as decimal(38, 9))
        as all_conversions_value_amount,
    cast(source.view_through_conversions as bigint) as view_through_conversions
from source
