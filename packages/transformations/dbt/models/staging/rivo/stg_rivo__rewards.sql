-- One row per Rivo reward the program has now.
with source as (
    select * from {{ source('rivo', 'rewards') }}
)

select
    source.id as reward_id,
    source.name as reward_name,
    source.enabled as is_enabled,
    source.reward_type,
    source.source as reward_source,
    source.points_type,
    source.points_amount as points_cost,
    source.reward_value,
    source.customer_points_get as value_per_point,
    source.increment_points_value as points_increment,
    source.min_points_to_redeem_value as min_points,
    source.max_points_to_spend_value as max_points,
    source.pretty_display_rewards as display_text,
    source.purchase_type,
    source.min_order_value_in_cents as min_order_value_cents,
    source.min_order_quantity,
    source.expiry_months,
    source.recurring_cycle_limit,
    source.product_id as shopify_product_id,
    source.variant_ids as shopify_variant_ids,
    source.min_vip_tier_id,
    source.redeemed_count,
    source.terms_of_service__reward_type as terms_reward_type,
    source.terms_of_service__applies_to as terms_applies_to,
    source.terms_of_service__show_tos as shows_terms,
    {{ utc_timestamp('source.created_at') }} as created_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at
from source
