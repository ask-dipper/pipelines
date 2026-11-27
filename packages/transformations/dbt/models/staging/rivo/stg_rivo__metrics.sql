-- One row per Rivo program metric and period, at its latest computation.
with source as (
    select * from {{ source('rivo', 'metrics') }}
)

select
    source.id as metric_id,
    source.metric_type,
    source.time_threshold as period,
    cast(source.score as decimal(38, 9)) as metric_value,
    {{ utc_timestamp('source.started_at') }} as period_started_at,
    {{ utc_timestamp('source.created_at') }} as computed_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at
from source
