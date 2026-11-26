with source as (
    select * from {{ source('gorgias', 'teams') }}
)

select
    source.id as team_id,
    source.name as team_name,
    source.description,
    source.members,
    {{ utc_timestamp('source.created_datetime') }} as created_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
