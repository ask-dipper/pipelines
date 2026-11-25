with source as (
    select * from {{ source('klaviyo', 'events') }}
)

select
    source.id as event_id,
    source.metric_id,
    source.profile_id,
    {{ utc_timestamp('source.datetime') }} as occurred_at,
    source.uuid as event_uuid,
    source.event_properties
from source
