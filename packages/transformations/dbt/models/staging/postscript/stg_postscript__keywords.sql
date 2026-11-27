-- One row per Postscript keyword the shop has now.
with source as (
    select * from {{ source('postscript', 'keywords') }}
)

select
    source.id as keyword_id,
    source.keyword,
    source.triggered_count,
    {{ utc_timestamp('source.created_at') }} as created_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at
from source
