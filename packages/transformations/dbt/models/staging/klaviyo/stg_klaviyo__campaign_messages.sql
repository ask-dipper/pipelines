with source as (
    select * from {{ source('klaviyo', 'campaign_messages') }}
),

sweeps as (
    select max(seen_at) as swept_at
    from {{ source('klaviyo', 'klaviyo_batch_evidence') }}
    where entity = 'campaign_messages'
)

select
    source.id as campaign_message_id,
    source.campaign_id,
    {{ json_text('source.definition', 'name') }} as message_name,
    {{ json_text('source.definition', 'status') }} as message_status,
    {{ utc_timestamp('source.created') }} as created_at,
    {{ utc_timestamp('source.updated') }} as updated_at,
    {{ utc_timestamp('source._seen_at') }} as source_last_seen_at
from source
cross join sweeps
-- A record the latest sweep did not read is one Klaviyo no longer returns.
where sweeps.swept_at is null or source._seen_at >= sweeps.swept_at
