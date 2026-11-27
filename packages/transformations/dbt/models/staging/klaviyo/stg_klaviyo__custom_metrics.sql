with source as (
    select * from {{ source('klaviyo', 'custom_metrics') }}
)

select
    source.id as custom_metric_id,
    source.name as custom_metric_name,
    {{ utc_timestamp('source.created') }} as created_at,
    {{ utc_timestamp('source.updated') }} as updated_at,
    source.definition
from source
