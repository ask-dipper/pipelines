-- Each reporting day's last read of GoodDay's inventory; raw keeps every read.
select
    {{ local_date(
        utc_timestamp('_snapshot_at'),
        reporting_time_zone()
    ) }} as inventory_date,
    {{ utc_timestamp('_snapshot_at') }} as snapshot_at,
    _dlt_id as inventory_row_id,
    _dlt_load_id as inventory_load_id,
    cast(merchant_id as bigint) as merchant_id,
    cast(item_id as bigint) as item_id,
    cast(channel_id as bigint) as channel_id,
    cast(location_id as bigint) as location_id,
    cast(parent_item_id as bigint) as parent_item_id,
    merchant_name,
    item_name,
    item_status,
    sku,
    channel_name,
    location_name,
    cast(on_hand_total as decimal(38, 9)) as on_hand_total_quantity,
    cast(on_hand_sellable as decimal(38, 9)) as on_hand_sellable_quantity,
    cast(on_hand_unsellable as decimal(38, 9)) as on_hand_unsellable_quantity,
    cast(on_hand_reserved as decimal(38, 9)) as on_hand_reserved_quantity,
    cast(on_hand_committed as decimal(38, 9)) as on_hand_committed_quantity,
    cast(on_hand_available as decimal(38, 9)) as on_hand_available_quantity,
    cast(available as decimal(38, 9)) as available_quantity,
    cast(ats as decimal(38, 9)) as ats_quantity,
    cast(inbound_total as decimal(38, 9)) as inbound_total_quantity,
    cast(inbound_available as decimal(38, 9)) as inbound_available_quantity,
    cast(fulfilled_total as decimal(38, 9)) as fulfilled_total_quantity,
    cast(transfer_in_transit as decimal(38, 9)) as transfer_in_transit_quantity,
    cast(return_total as decimal(38, 9)) as return_total_quantity,
    {{ utc_timestamp('updated_at') }} as source_updated_at
from {{ source('goodday', 'inventory_by_item') }}
where _snapshot_at in (
    select max(reads._snapshot_at)
    from {{ source('goodday', 'inventory_by_item') }} as reads
    group by {{ local_date(
        utc_timestamp('reads._snapshot_at'),
        reporting_time_zone()
    ) }}
)
