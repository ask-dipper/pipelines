with source as (
    select * from {{ source('klaviyo', 'list_members') }}
)

select
    source.list_id,
    source.profile_id,
    {{ utc_timestamp('source.joined_group_at') }} as joined_at
from source
