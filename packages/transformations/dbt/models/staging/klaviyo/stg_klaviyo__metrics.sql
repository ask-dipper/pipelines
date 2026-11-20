with source as (
    select * from {{ source('klaviyo', 'metrics') }}
),

sweeps as (
    select max(seen_at) as swept_at
    from {{ source('klaviyo', 'klaviyo_batch_evidence') }}
    where entity = 'metrics'
)

select
    source.id as metric_id,
    source.name as metric_name,
    {{ utc_timestamp('source.created') }} as created_at,
    {{ utc_timestamp('source.updated') }} as updated_at,
    {{ json_text('source.integration', 'id') }} as integration_id,
    {{ json_text('source.integration', 'name') }} as integration_name,
    {{ json_text('source.integration', 'category') }} as integration_category,
    {{ utc_timestamp('source._seen_at') }} as source_last_seen_at
from source
cross join sweeps
-- A record the latest sweep did not read is one Klaviyo no longer returns.
where sweeps.swept_at is null or source._seen_at >= sweeps.swept_at
