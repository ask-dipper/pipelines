with actions as (
    select *
    from {{ source(
        'meta_ads_breakdowns', 'ad_insights_placement__actions'
    ) }}
),

action_values as (
    select *
    from {{ source(
        'meta_ads_breakdowns', 'ad_insights_placement__action_values'
    ) }}
),

insights as (
    select * from {{ source('meta_ads_breakdowns', 'ad_insights_placement') }}
),

combined as (
    select
        actions.value as action_quantity,
        action_values.value as action_value_amount,
        coalesce(actions._dlt_parent_id, action_values._dlt_parent_id)
            as parent_id,
        coalesce(actions.action_type, action_values.action_type) as action_type
    from actions
    full outer join action_values
        on
            actions._dlt_parent_id = action_values._dlt_parent_id
            and actions.action_type = action_values.action_type
)

select
    insights.ad_id,
    insights.date_start as report_date,
    insights.publisher_platform,
    insights.platform_position,
    combined.action_type,
    combined.action_quantity,
    combined.action_value_amount
from combined
inner join insights
    on combined.parent_id = insights._dlt_id
