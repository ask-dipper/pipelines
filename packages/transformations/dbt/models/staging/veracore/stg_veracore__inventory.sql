with balances as (
    select * from {{ source('veracore', 'inventory__warehouse_balances') }}
),

offers as (
    select * from {{ source('veracore', 'inventory') }}
)

select
    offers.id as offer_id,
    balances.warehouse_system_id,
    balances.warehouse_name,
    offers.title as offer_title,
    offers.unit_of_measure,
    balances.available as available_quantity,
    balances.available_with_reserved as available_with_reserved_quantity
from balances
inner join offers on balances._dlt_parent_id = offers._dlt_id
