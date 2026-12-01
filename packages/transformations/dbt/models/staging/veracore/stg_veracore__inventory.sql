-- Every enabled VeraCore system (ADR 0067); keys are unique per connection.
with balances as (
    {{ union_connections('veracore', 'inventory__warehouse_balances') }}
),

offers as (
    {{ union_connections('veracore', 'inventory') }}
)

select
    offers.connection,
    offers.id as offer_id,
    balances.warehouse_system_id,
    balances.warehouse_name,
    offers.title as offer_title,
    offers.unit_of_measure,
    balances.available as available_quantity,
    balances.available_with_reserved as available_with_reserved_quantity
from balances
inner join offers
    on
        balances.connection = offers.connection
        and balances._dlt_parent_id = offers._dlt_id
