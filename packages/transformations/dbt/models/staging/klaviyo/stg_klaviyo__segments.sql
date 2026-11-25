with source as (
    select * from {{ source('klaviyo', 'segments') }}
)

select
    source.id as segment_id,
    source.name as segment_name,
    source.is_active,
    source.is_starred,
    {{ utc_timestamp('source.created') }} as created_at,
    {{ utc_timestamp('source.updated') }} as updated_at
from source
