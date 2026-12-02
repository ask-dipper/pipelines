with source as (
    select * from {{ source('meta_ads_objects', 'ad_creatives') }}
)

select
    source.id as ad_creative_id,
    source.account_id,
    source.name as ad_creative_name,
    source.status,
    source.object_type,
    source.title,
    source.body,
    source.call_to_action_type,
    source.link_url,
    source.url_tags,
    source.effective_object_story_id,
    source.object_story_spec,
    source.asset_feed_spec,
    source.image_hash,
    source.image_url,
    source.video_id,
    source.thumbnail_url
from source
