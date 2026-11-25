with source as (
    select * from {{ source('klaviyo', 'campaign_messages') }}
)

select
    source.id as campaign_message_id,
    source.campaign_id,
    {{ json_text('source.definition', 'name') }} as message_name,
    {{ json_text('source.definition', 'status') }} as message_status,
    {{ utc_timestamp('source.created') }} as created_at,
    {{ utc_timestamp('source.updated') }} as updated_at
from source
