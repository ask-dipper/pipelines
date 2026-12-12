with billing as (
    {{ union_connections('extensiv', 'order_billing') }}
),

charges as (
    {{ union_connections('extensiv', 'order_billing__charges') }}
)

select
    billing.connection,
    billing.read_only__order_id as order_id,
    billing.invoice_number,
    charges.charge_index,
    charges.detail_index,
    charges.charge_type,
    charges.subtotal,
    charges.sku,
    charges.charge_per_unit,
    charges.num_units,
    cast(
        case
            when
                charges.charge_per_unit is not null
                and charges.num_units is not null
                then charges.charge_per_unit * charges.num_units
            when count(*) over (
                partition by
                    billing.connection, billing._dlt_id, charges.charge_index
            ) = 1 then charges.subtotal
        end as decimal(38, 9)
    ) as charge_amount
from charges
inner join billing
    on
        charges.connection = billing.connection
        and charges._dlt_parent_id = billing._dlt_id
