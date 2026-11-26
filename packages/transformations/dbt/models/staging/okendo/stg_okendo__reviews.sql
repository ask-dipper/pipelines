with source as (
    select * from {{ source('okendo', 'reviews') }}
)

select
    source.review_id,
    source.product_id as okendo_product_id,
    case
        when source.product_id like 'shopify-%'
            then try_cast(substr(source.product_id, 9) as bigint)
    end as shopify_product_id,
    try_cast(source.variant_id as bigint) as shopify_variant_id,
    source.product_name,
    source.variant_name,
    source.status,
    source.rating,
    source.title,
    source.body,
    {{ utc_timestamp('source.date_created') }} as created_at,
    source.is_recommended,
    source.is_incentivized,
    source.contains_profanity,
    source.sentiment,
    source.helpful_count,
    source.unhelpful_count,
    source.tags,
    source.media,
    source.attributes_with_rating,
    source.product_attributes,
    try_cast(source.order__order_id as bigint) as shopify_order_id,
    source.order__order_number as order_number,
    source.reviewer__name as reviewer_name,
    source.reviewer__display_name as reviewer_display_name,
    source.reviewer__email as reviewer_email,
    source.reviewer__is_verified as reviewer_is_verified,
    source.reviewer__verified_status as reviewer_verified_status,
    source.reviewer__location__country__code as reviewer_country_code,
    source.reviewer__location__zone_code as reviewer_zone_code,
    source.reply__body as reply_body,
    {{ utc_timestamp('source.reply__date_created') }} as replied_at,
    source.reply__is_private as reply_is_private,
    source.reward__type as reward_type,
    source.reward__value as reward_value
from source
