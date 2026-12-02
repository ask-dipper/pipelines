with source as (
    select * from {{ source('meta_ads_objects', 'ad_images') }}
)

select
    source.id as ad_image_id,
    source.hash as image_hash,
    source.account_id,
    source.name as image_name,
    source.status,
    source.width,
    source.height,
    source.original_width,
    source.original_height,
    source.permalink_url,
    source.url as image_url,
    {{ utc_timestamp('source.created_time') }} as created_at,
    {{ utc_timestamp('source.updated_time') }} as updated_at
from source
