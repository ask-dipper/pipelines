with source as (
    select * from {{ source('tiktok_ads', 'ads') }}
)

select
    source.ad_id,
    source.adgroup_id as ad_group_id,
    source.campaign_id,
    source.advertiser_id,
    source.ad_name,
    source.ad_format,
    source.ad_text,
    source.call_to_action,
    source.landing_page_url,
    source.video_id,
    source.identity_id,
    source.identity_type,
    source.identity_authorized_bc_id as identity_business_center_id,
    source.tiktok_item_id as spark_ad_post_id,
    source.operation_status,
    source.secondary_status,
    {{ utc_timestamp_from_text('source.create_time') }} as created_at,
    {{ utc_timestamp_from_text('source.modify_time') }} as updated_at
from source
