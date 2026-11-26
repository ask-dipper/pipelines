with source as (
    select * from {{ source('gorgias', 'events') }}
)

select
    source.id as event_id,
    source.type as event_type,
    source.object_type,
    source.object_id,
    source.user_id,
    source.data,
    source.context,
    {{ utc_timestamp('source.created_datetime') }} as created_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
