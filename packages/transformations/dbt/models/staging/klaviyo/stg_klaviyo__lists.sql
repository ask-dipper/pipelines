with source as (
    select * from {{ source('klaviyo', 'lists') }}
)

select
    source.id as list_id,
    source.name as list_name,
    source.opt_in_process,
    {{ utc_timestamp('source.created') }} as created_at,
    {{ utc_timestamp('source.updated') }} as updated_at
from source
