with source as (
    select * from {{ source('klaviyo', 'mapped_metrics') }}
)

select
    source.id as mapped_metric_id,
    source.metric_id,
    source.custom_metric_id,
    {{ utc_timestamp('source.updated') }} as updated_at
from source
