with source as (
    select * from {{ source('tiktok_ads', 'spark_ad_posts') }}
)

select
    source.item_id as spark_ad_post_id,
    source.post_text,
    source.post_status,
    source.identity_id,
    source.tiktok_name,
    source.ad_auth_status,
    cast(source.auth_start_time as timestamp) as authorized_from,
    cast(source.auth_end_time as timestamp) as authorized_until,
    cast(source.invite_start_time as timestamp) as invited_at,
    cast(source.duration as decimal(38, 9)) as duration_seconds,
    cast(source.width as bigint) as width_pixels,
    cast(source.height as bigint) as height_pixels,
    source.poster_url,
    source.preview_url
from source
