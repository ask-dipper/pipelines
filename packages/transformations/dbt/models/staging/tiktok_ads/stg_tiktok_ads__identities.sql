with source as (
    select * from {{ source('tiktok_ads', 'identities') }}
)

select
    source.identity_id,
    source.identity_type,
    source.identity_authorized_bc_id as identity_business_center_id,
    source.display_name,
    source.profile_image as profile_image_url,
    source.available_status
from source
