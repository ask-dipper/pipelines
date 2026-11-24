with source as (
    select * from {{ source('klaviyo', 'campaigns') }}
),

sweeps as (
    select max(seen_at) as swept_at
    from {{ source('klaviyo', 'klaviyo_batch_evidence') }}
    where entity = 'campaigns'
)

select
    source.id as campaign_id,
    {{ json_text('source.definition', 'name') }} as campaign_name,
    cast(
        {{ json_text('source.definition', 'archived') }} as boolean
    ) as is_archived,
    {{ json_text('source.definition', 'builder') }} as builder,
    {{ utc_timestamp('source.created_at') }} as created_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at,
    {{ utc_timestamp('source._seen_at') }} as source_last_seen_at
from source
cross join sweeps
-- A record the latest sweep did not read is one Klaviyo no longer returns.
where sweeps.swept_at is null or source._seen_at >= sweeps.swept_at
