-- One row per Rivo referral, as it is now.
with source as (
    select * from {{ source('rivo', 'referrals') }}
)

select
    source.id as referral_id,
    source.referral_campaign_id,
    source.referrer_customer_id as referrer_rivo_customer_id,
    source.referred_customer_id as referred_rivo_customer_id,
    source.referred_email,
    source.status as referral_status,
    source.block_reason,
    source.advocate_reward_status,
    source.referrer_discount_code,
    source.referred_discount_code,
    source.referrer_order_id as referrer_shopify_order_id,
    source.referred_order_id as referred_shopify_order_id,
    source.additional_details,
    source.signup_ip,
    source.visitor_token,
    {{ utc_timestamp('source.created_at') }} as created_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at,
    {{ utc_timestamp('source.claimed_at') }} as claimed_at,
    {{ utc_timestamp('source.status_last_changed_at') }} as status_changed_at,
    {{ utc_timestamp('source.referrer_discount_code_used_at') }}
        as referrer_discount_code_used_at,
    {{ utc_timestamp('source.referred_discount_code_used_at') }}
        as referred_discount_code_used_at,
    {{ utc_timestamp('source.advocate_reward_status_last_updated_at') }}
        as advocate_reward_status_changed_at
from source
