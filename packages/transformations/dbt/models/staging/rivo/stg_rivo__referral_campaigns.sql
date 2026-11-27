-- One row per Rivo referral campaign the program has now.
with source as (
    select * from {{ source('rivo', 'referral_campaigns') }}
)

select
    source.id as referral_campaign_id,
    source.name as referral_campaign_name,
    source.status as referral_campaign_status,
    source.display_type,
    source.advocate_reward_id,
    source.friend_reward_id,
    source.completion_minimum_spend_in_cents as min_friend_order_cents,
    {{ utc_timestamp('source.expires_at') }} as expires_at,
    {{ utc_timestamp('source.created_at') }} as created_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at
from source
