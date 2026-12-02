with actions as (
    select *
    from {{ source('meta_ads_insights', 'ad_insights__cost_per_action_type') }}
),

insights as (
    select * from {{ source('meta_ads_insights', 'ad_insights') }}
)

select
    insights.ad_id,
    insights.date_start as report_date,
    actions.action_type,
    actions.value as action_value,
    actions.click_1d as click_1d_value,
    actions.click_7d as click_7d_value,
    actions.view_1d as view_1d_value
from actions
inner join insights
    on actions._dlt_parent_id = insights._dlt_id
