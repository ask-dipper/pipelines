with source as (
    select * from {{ source('klaviyo', 'segment_members') }}
)

select
    source.segment_id,
    source.profile_id,
    {{ utc_timestamp('source.joined_group_at') }} as joined_at
from source
