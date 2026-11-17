with source as (
    select * from {{ source('klaviyo', 'custom_metrics') }}
),

sweeps as (
    select max(seen_at) as swept_at
    from {{ source('klaviyo', 'klaviyo_batch_evidence') }}
    where entity = 'custom_metrics'
)

select
    source.id as custom_metric_id,
    source.name as custom_metric_name,
    {{ utc_timestamp('source.created') }} as created_at,
    {{ utc_timestamp('source.updated') }} as updated_at,
    source.definition,
    {{ utc_timestamp('source._seen_at') }} as source_last_seen_at,
    source._seen_at < sweeps.swept_at as is_deleted_at_source
from source
cross join sweeps
