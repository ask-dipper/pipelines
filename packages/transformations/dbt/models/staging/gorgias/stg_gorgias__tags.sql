with source as (
    select * from {{ source('gorgias', 'tags') }}
)

select
    source.id as tag_id,
    source.name as tag_name,
    source.description,
    source.usage as ticket_count,
    {{ utc_timestamp('source.created_datetime') }} as created_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
-- A deleted tag Gorgias still lists is left out.
where source.deleted_datetime is null
