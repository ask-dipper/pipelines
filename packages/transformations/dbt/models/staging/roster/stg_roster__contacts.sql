with source as (
    select * from {{ source('roster', 'contacts') }}
)

select
    source.contact_id,
    source.first_name,
    source.last_name,
    source.email_address as email,
    source.phone_number as phone,
    source.program__program_id as program_id,
    source.program__program_key as program_key,
    source.program__program_name as program_name,
    {{ utc_timestamp_from_text('source.program__date_added', try_cast=true) }}
        as program_added_at,
    source.referral_link,
    source.referral_link_ids,
    source.sharable_codes as shareable_codes,
    source.magic_code,
    source.instagram_handles,
    source.tiktok_handles,
    source.facebook_handles,
    source.twitter_handles,
    source.shipping_address__city as shipping_city,
    source.shipping_address__province as shipping_state,
    source.shipping_address__country as shipping_country,
    source.shipping_address__postal_code as shipping_postal_code,
    source.shipping_address__street as shipping_street,
    source.shipping_address__street2 as shipping_street_2,
    source.contact_owner_email as owner_email,
    source.tags,
    source.date_of_birth,
    source.life_time_points as lifetime_points,
    {{
        utc_timestamp_from_text(
            'source.last_accessed_portal_date', try_cast=true
        )
    }} as last_portal_access_at,
    {{ utc_timestamp_from_text('source.terms_agreement_date', try_cast=true) }}
        as terms_agreed_at,
    {{ utc_timestamp_from_text('source.date_added', try_cast=true) }}
        as added_at,
    {{ utc_timestamp('source._synced_at') }} as source_last_seen_at
from source
