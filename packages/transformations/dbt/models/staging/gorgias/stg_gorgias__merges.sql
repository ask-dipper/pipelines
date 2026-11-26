-- Each ticket or customer merged away, with the record it now lives in.
-- A survivor merged away later is followed to the last one.
with recursive merged as (
    select
        object_type,
        coalesce(data__source_ticket__id, data__source_customer_id) as merged_id,
        object_id as survivor_id,
        created_datetime
    from {{ source('gorgias', 'events') }}
    where
        type in ('ticket-merged', 'customer-merged')
        and coalesce(data__source_ticket__id, data__source_customer_id)
        is not null
),

chains as (
    select
        object_type,
        merged_id,
        survivor_id,
        created_datetime,
        1 as depth
    from merged
    union all
    select
        chains.object_type,
        chains.merged_id,
        merged.survivor_id,
        chains.created_datetime,
        chains.depth + 1 as depth
    from chains
    inner join merged
        on
            chains.object_type = merged.object_type
            and chains.survivor_id = merged.merged_id
    where chains.depth < 50
)

select
    object_type,
    merged_id,
    survivor_id,
    {{ utc_timestamp('created_datetime') }} as merged_at
from chains
qualify
    row_number() over (
        partition by object_type, merged_id
        order by depth desc
    ) = 1
