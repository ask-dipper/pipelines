-- One row per Northbeam ad, day, traffic kind, platform, accounting mode,
-- attribution model and window. Each load of a day replaces every raw row of
-- that day, so numbers Northbeam restates and rows it no longer reports leave
-- with the old load. Spend, impressions and visits repeat on every mode,
-- model and window of an ad's day: sum them over one of each. The short and
-- the long attribution windows load as two raw tables of the same columns.
with source as (
    {%- for table in ['sales', 'sales_long_windows'] %}
        {%- if not loop.first %}
            union all
        {%- endif %}
        select
            date,
            campaign_name,
            campaign_id,
            adset_name,
            adset_id,
            ad_name,
            ad_id,
            kind,
            platform,
            status,
            accounting_mode,
            attribution_model,
            attribution_window,
            spend,
            impressions,
            visits,
            new_visits,
            transactions,
            transactions_first_time,
            revenue,
            revenue_first_time,
            revenue_attributed,
            revenue_attributed_first_time,
            attribution_model_id
        from {{ source('northbeam', table) }}
    {%- endfor %}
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
    nullif(source.status, '') as ad_status,
    case source.accounting_mode
        when 'Cash snapshot' then 'cash'
        when 'Accrual performance' then 'accrual'
    end as accounting_mode
from source
