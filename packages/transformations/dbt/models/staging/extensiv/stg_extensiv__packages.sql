-- Every enabled Extensiv account (ADR 0067); keys are unique per connection.
with packages as (
    {{ union_connections('extensiv', 'orders__packages') }}
),

orders as (
    {{ union_connections('extensiv', 'orders') }}
)

select
    packages.connection,
    packages.package_id,
    orders.read_only__order_id as order_id,
    packages.package_type_id,
    packages.package_def_identifier__name as package_definition,
    packages.description as package_description,
    packages.carton_id,
    packages.ucc128 as ucc128_label,
    packages.length,
    packages.width,
    packages.height,
    packages.weight,
    packages.cod as is_cash_on_delivery,
    {{ utc_timestamp('packages.create_date') }} as created_at
from packages
inner join orders
    on
        packages.connection = orders.connection
        and packages._dlt_parent_id = orders._dlt_id
