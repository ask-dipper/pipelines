-- One row per Rivo customer now, members and guests.
with source as (
    select * from {{ source('rivo', 'customers') }}
)

select
    source.id as customer_id,
    source.email,
    source.first_name,
    source.last_name,
    source.dob as date_of_birth,
    source.accepts_marketing,
    source.verified_email as has_verified_email,
    source.orders_count,
    source.total_spent as total_spent_amount,
    source.shopify_tags,
    source.loyalty_status,
    source.points_tally as points_balance,
    cast(source.credits_tally as decimal(38, 9)) as credits_balance,
    source.lifetime_earnings_tally as lifetime_points_earned,
    source.vip_tier,
    source.next_vip_tier,
    source.referral_code,
    source.referral_url,
    source.completed_earning_rule_ids,
    {{ utc_timestamp('source.points_expire_at') }} as points_expire_at,
    {{ utc_timestamp('source.dob_last_updated_at') }}
        as date_of_birth_updated_at,
    {{ utc_timestamp('source.loyalty_status_last_changed_at') }}
        as loyalty_status_changed_at,
    {{ utc_timestamp('source.remote_updated_at') }} as shopify_updated_at
from source
