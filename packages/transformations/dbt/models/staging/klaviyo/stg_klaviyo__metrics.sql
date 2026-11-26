with source as (
    select * from {{ source('klaviyo', 'metrics') }}
)

select
    source.id as metric_id,
    source.name as metric_name,
    {{ utc_timestamp('source.created') }} as created_at,
    {{ utc_timestamp('source.updated') }} as updated_at,
    {{ json_text('source.integration', 'id') }} as integration_id,
    {{ json_text('source.integration', 'name') }} as integration_name,
    {{ json_text('source.integration', 'category') }} as integration_category
from source
