-- One row per Postscript SMS subscriber at the latest state read, opted out
-- ones included. Raw holds only subscribers Postscript still lists: each
-- load of subscriber_ids deletes the rest.
with source as (
    select * from {{ source('postscript', 'subscribers') }}
)

select
    source.id as subscriber_id,
    source.ps_id,
    source.email,
    source.phone_number,
    nullif(source.shopify_customer_id, 0) as shopify_customer_id,
    {{ utc_timestamp('source.created_at') }} as created_at,
    {{ utc_timestamp('source.updated_at') }} as updated_at,
    source.subscriptions__promotional__can_send as can_send_promotional,
    source.subscriptions__transactional__can_send as can_send_transactional,
    source.properties,
    source.data as subscriber_data,
    source.tags
from source
