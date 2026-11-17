with source as (
    select * from {{ source('klaviyo', 'mapped_metrics') }}
),

sweeps as (
    select max(seen_at) as swept_at
    from {{ source('klaviyo', 'klaviyo_batch_evidence') }}
    where entity = 'mapped_metrics'
)

select
    source.id as mapped_metric_id,
    source.metric_id,
    source.custom_metric_id,
    {{ utc_timestamp('source.updated') }} as updated_at,
    {{ utc_timestamp('source._seen_at') }} as source_last_seen_at,
    source._seen_at < sweeps.swept_at as is_deleted_at_source
from source
cross join sweeps
