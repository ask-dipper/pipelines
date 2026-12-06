with source as (
    select * from {{ source('roster', 'clicks') }}
)

select
    source.click_id,
    cast(source.ambassador__contact_id as bigint) as ambassador_contact_id,
    source.ambassador__email_address as ambassador_email,
    source.ambassador__first_name as ambassador_first_name,
    source.ambassador__last_name as ambassador_last_name,
    source.referral_link_id,
    source.landing_page_url,
    source.referrer_url,
    source.user_agent,
    source.query_params,
    source.utm_params,
    {{ utc_timestamp_from_text('source.created_at') }} as clicked_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
