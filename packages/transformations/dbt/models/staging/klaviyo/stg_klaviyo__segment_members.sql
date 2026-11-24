with source as (
    select * from {{ source('klaviyo', 'segment_members') }}
),

sweeps as (
    select max(seen_at) as swept_at
    from {{ source('klaviyo', 'klaviyo_batch_evidence') }}
    where entity = 'segment_members'
)

select
    source.segment_id,
    source.profile_id,
    {{ utc_timestamp('source.joined_group_at') }} as joined_at,
    {{ utc_timestamp('source._seen_at') }} as source_last_seen_at
from source
cross join sweeps
-- A record the latest sweep did not read is one Klaviyo no longer returns.
where sweeps.swept_at is null or source._seen_at >= sweeps.swept_at
