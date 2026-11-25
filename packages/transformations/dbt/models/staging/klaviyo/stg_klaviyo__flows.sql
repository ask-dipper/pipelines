with source as (
    select * from {{ source('klaviyo', 'flows') }}
)

select
    source.id as flow_id,
    source.name as flow_name,
    source.status as flow_status,
    source.archived as is_archived,
    source.trigger_type,
    {{ utc_timestamp('source.created') }} as created_at,
    {{ utc_timestamp('source.updated') }} as updated_at
from source
