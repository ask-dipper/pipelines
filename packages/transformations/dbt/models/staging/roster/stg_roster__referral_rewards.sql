with source as (
    select * from {{ source('roster', 'referral_rewards') }}
),

deleted as (
    select
        row_key,
        confirmed_at
    from {{ source('roster', 'deletions') }}
    where table_name = 'referral_rewards'
)

select
    source.referral_reward_id,
    cast(source.attribution_id as bigint) as attribution_id,
    cast(source.ambassador__contact_id as bigint) as ambassador_contact_id,
    source.ambassador__email_address as ambassador_email,
    source.ambassador__first_name as ambassador_first_name,
    source.ambassador__last_name as ambassador_last_name,
    source.reward_type,
    cast(source.reward_value as decimal(38, 9)) as reward_value,
    source.status as reward_status,
    source.internal_note,
    cast(source.order_details__order_id as bigint) as roster_order_id,
    source.order_details__external_order_id as external_order_id,
    source.order_details__external_order_number as external_order_number,
    cast(source.order_details__order_date as timestamp) as ordered_at,
    cast(source.order_details__order_subtotal as decimal(38, 9))
        as order_subtotal_amount,
    cast(source.reward_settings__reward_setting_id as bigint)
        as reward_setting_id,
    cast(source.reward_settings__program_id as bigint) as program_id,
    source.reward_settings__type as reward_calculation_type,
    cast(source.reward_settings__amount as decimal(38, 9)) as reward_rate,
    source.reward_settings__approval_method as approval_method,
    source.reward_settings__recurrence as reward_recurrence,
    cast(source.reward_settings__start_date as timestamp)
        as reward_setting_started_at,
    cast(source.reward_settings__end_date as timestamp)
        as reward_setting_ended_at,
    cast(source.created_at as timestamp) as created_at,
    cast(source.updated_at as timestamp) as updated_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
left join deleted on source.referral_reward_id = deleted.row_key
-- A row read again after its deletion was confirmed is live again.
where
    deleted.row_key is null
    or source._synced_at >= deleted.confirmed_at
