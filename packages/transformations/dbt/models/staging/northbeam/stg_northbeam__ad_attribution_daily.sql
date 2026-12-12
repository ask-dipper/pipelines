-- One row per Northbeam ad, day, traffic kind, platform, accounting mode,
-- attribution model and window. Each load of a day replaces every raw row of
-- that day, so numbers Northbeam restates and rows it no longer reports leave
-- with the old load. Spend, impressions and visits repeat on every mode,
-- model and window of an ad's day: sum them over one of each.
with source as (
    select * from {{ source('northbeam', 'sales') }}
)

select
    source.date as report_date,
    source.campaign_id,
    source.campaign_name,
    source.adset_id as ad_set_id,
    source.adset_name as ad_set_name,
    source.ad_id,
    source.ad_name,
    source.kind as traffic_kind,
    source.platform,
    source.attribution_model_id,
    source.attribution_model as attribution_model_name,
    source.attribution_window,
    cast(nullif(source.spend, '') as decimal(38, 9)) as spend_amount,
    cast(nullif(source.impressions, '') as bigint) as impressions,
    cast(nullif(source.visits, '') as bigint) as visits,
    cast(nullif(source.new_visits, '') as bigint) as new_visits,
    cast(nullif(source.transactions, '') as decimal(38, 9))
        as attributed_orders,
    cast(nullif(source.transactions_first_time, '') as decimal(38, 9))
        as first_time_attributed_orders,
    cast(nullif(source.transactions_returning, '') as decimal(38, 9))
        as returning_attributed_orders,
    cast(
        coalesce(
            nullif(source.revenue_returning, ''),
            nullif(source.revenue_attributed_returning, '')
        ) as decimal(38, 9)
    ) as returning_revenue_amount,
    -- Cash rows carry revenue in rev, accrual rows in revAttributed.
    cast(
        coalesce(
            nullif(source.revenue, ''), nullif(source.revenue_attributed, '')
        ) as decimal(38, 9)
    ) as revenue_amount,
    cast(
        coalesce(
            nullif(source.revenue_first_time, ''),
            nullif(source.revenue_attributed_first_time, '')
        ) as decimal(38, 9)
    ) as first_time_revenue_amount,
    nullif(source.breakdown_category_northbeam, '') as category,
    nullif(source.breakdown_platform_northbeam, '') as platform_group,
    nullif(source.breakdown_revenue_source_northbeam, '') as revenue_source,
    nullif(source.breakdown_targeting_northbeam, '') as targeting,
    nullif(source.status, '') as ad_status,
    case source.accounting_mode
        when 'Cash snapshot' then 'cash'
        when 'Accrual performance' then 'accrual'
    end as accounting_mode
from source
