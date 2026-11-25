with source as (
    select * from {{ source('shopify_gift_cards', 'gift_cards') }}
)

select
    shop_id,
    day,
    currency_code,
    starting_gift_card_balance as starting_balance_amount,
    issued_gift_card_balance as issued_balance_amount,
    sold_gift_card_balance as sold_balance_amount,
    adjusted_gift_card_value as adjusted_amount,
    disabled_gift_card_value as disabled_amount,
    ending_gift_card_balance as ending_balance_amount,
    gift_card_balance_net_change as net_change_amount,
    cast(gift_cards_issued as bigint) as gift_cards_issued,
    cast(gift_cards_adjusted as bigint) as gift_cards_adjusted,
    cast(gift_cards_disabled as bigint) as gift_cards_disabled,
    _run_id as source_run_id,
    {{ utc_timestamp('_observed_at') }} as source_observed_at,
    _api_version as source_api_version,
    cast(_extraction_revision as bigint) as source_extraction_revision
from source
