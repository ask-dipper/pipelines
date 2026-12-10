with images as (
    select * from {{ source('tiktok_ads', 'ads__image_ids') }}
),

ads as (
    select * from {{ source('tiktok_ads', 'ads') }}
)

select
    ads.ad_id,
    images.value as image_id,
    cast(images._dlt_list_idx as bigint) as image_position
from images
inner join ads
    on images._dlt_parent_id = ads._dlt_id
