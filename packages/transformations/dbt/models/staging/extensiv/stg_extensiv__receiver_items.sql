-- Every enabled Extensiv account (ADR 0067); keys are unique per connection.
with items as (
    {{ union_connections('extensiv', 'receivers__items') }}
),

receivers as (
    {{ union_connections('extensiv', 'receivers') }}
)

select
    items.connection,
    items.read_only__receive_item_id as receive_item_id,
    receivers.read_only__receiver_id as receiver_id,
    items._dlt_list_idx as item_index,
    items.item_identifier__id as item_id,
    items.item_identifier__sku as sku,
    items.read_only__unit_identifier__name as unit,
    items.qty as quantity,
    items.secondary_qty as secondary_quantity,
    items.location_info__display as location_name,
    items.on_hold as is_on_hold,
    items.weight_imperial as weight_lb,
    items.weight_metric as weight_kg,
    coalesce(items.qualifier, '') as qualifier,
    {{ utc_timestamp('items.read_only__fully_shipped_date') }}
        as fully_shipped_at
from items
inner join receivers
    on
        items.connection = receivers.connection
        and items._dlt_parent_id = receivers._dlt_id
