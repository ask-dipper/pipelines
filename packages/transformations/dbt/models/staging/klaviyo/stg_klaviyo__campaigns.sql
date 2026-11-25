with source as (
    select * from {{ source('klaviyo', 'campaigns') }}
)

select
    source.id as campaign_id,
    {{ json_text('source.definition', 'name') }} as campaign_name,
    cast(
        {{ json_text('source.definition', 'archived') }} as boolean
    ) as is_archived,
    {{ json_text('source.definition', 'builder') }} as builder,
    {{ utc_timestamp('source.created_at') }} as created_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at
from source
