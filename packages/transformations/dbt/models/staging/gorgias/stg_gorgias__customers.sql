with source as (
    select * from {{ source('gorgias', 'customers') }}
),

deleted as (
    select distinct object_id
    from {{ source('gorgias', 'events') }}
    where type = 'customer-deleted'
)

select
    source.id as customer_id,
    source.external_id,
    source.email,
    source.name,
    source.firstname as first_name,
    source.lastname as last_name,
    source.language,
    source.timezone as time_zone,
    source.note,
    source.channels,
    {{ utc_timestamp('source.created_datetime') }} as created_at,
    {{ utc_timestamp('source.updated_datetime') }} as updated_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
-- Gorgias keeps no deleted customer; its customer-deleted events name them.
left join deleted on source.id = deleted.object_id
where deleted.object_id is null
