with source as (
    select * from {{ source('gorgias', 'users') }}
)

select
    source.id as user_id,
    source.external_id,
    source.email,
    source.name,
    source.firstname as first_name,
    source.lastname as last_name,
    source.role__name as user_role,
    source.active as is_active,
    source.timezone as time_zone,
    source.language,
    {{ utc_timestamp('source.created_datetime') }} as created_at,
    {{ utc_timestamp('source.updated_datetime') }} as updated_at,
    {{ utc_timestamp('source.deactivated_datetime') }} as deactivated_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
