with source as (
    select * from {{ source('shopify_orders', 'orders') }}
),

renamed as (
    select
        shop_id,
        order_id,
        note,
        source_identifier,
        app_id,
        app_name,
        channel_id,
        channel_app_id,
        channel_app_title,
        journey_ready,
        cast(journey_customer_order_index as bigint)
            as journey_customer_order_index,
        cast(journey_days_to_conversion as bigint)
            as journey_days_to_conversion,
        cast(journey_moments_count as bigint) as journey_moments_count,
        journey_moments_count_precision,
        first_visit_id,
        {{ utc_timestamp('first_visit_occurred_at') }}
            as first_visit_occurred_at,
        first_visit_source,
        first_visit_source_type,
        first_visit_source_description,
        first_visit_landing_page,
        first_visit_referrer_url,
        first_visit_referral_code,
        first_visit_utm_source,
        first_visit_utm_medium,
        first_visit_utm_campaign,
        first_visit_utm_content,
        first_visit_utm_term,
        last_visit_id,
        {{ utc_timestamp('last_visit_occurred_at') }} as last_visit_occurred_at,
        last_visit_source,
        last_visit_source_type,
        last_visit_source_description,
        last_visit_landing_page,
        last_visit_referrer_url,
        last_visit_referral_code,
        last_visit_utm_source,
        last_visit_utm_medium,
        last_visit_utm_campaign,
        last_visit_utm_content,
        last_visit_utm_term
    from source
)

select * from renamed
