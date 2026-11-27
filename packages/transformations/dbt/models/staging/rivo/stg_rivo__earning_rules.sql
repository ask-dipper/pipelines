-- One row per Rivo way to earn points the program has now.
with source as (
    select * from {{ source('rivo', 'earning_rules') }}
)

select
    source.id as earning_rule_id,
    source.name as earning_rule_name,
    source.title,
    source.status as earning_rule_status,
    source.trigger as earning_trigger,
    source.points_type,
    source.points_amount as points_awarded,
    source.credits_amount,
    source.balance_amount as points_per_spend_unit,
    source.currency_base_amount as spend_unit,
    source.multi_balance_settings_by_tiers as points_by_vip_tier,
    source.multipliers,
    source.pretty_earnings_text as display_text,
    source.hidden_from_ui as is_hidden
from source
