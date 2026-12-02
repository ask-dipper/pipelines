with source as (
    select * from {{ source('meta_ads_objects', 'ad_videos') }}
)

select
    source.id as video_id,
    source.title as video_title,
    source.description as video_description,
    source.length as length_seconds,
    source.permalink_url,
    source.picture as thumbnail_url,
    {{ utc_timestamp('source.created_time') }} as created_at,
    {{ utc_timestamp('source.updated_time') }} as updated_at
from source
