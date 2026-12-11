-- Every enabled VeraCore system (ADR 0067); keys are unique per connection.
with products as (
    {{ union_connections('veracore', 'orders__products') }}
),

orders as (
    {{ union_connections('veracore', 'orders') }}
)

select
    orders.connection,
    orders.id as order_id,
    products._dlt_list_idx as product_index,
    products.shipment_number,
    products.shipping_unit_number,
    products.line_number as order_line_number,
    products.offer_id,
    products.offer_title,
    products.offer_quantity_ordered,
    products.price as offer_price,
    products.price_type as offer_price_type,
    products.product_id,
    products.product_description,
    products.quantity_ordered,
    products.weight as product_weight,
    products.weight_type as product_weight_unit,
    products.requested_shipping_option,
    products.requested_freight_carrier as requested_carrier,
    products.requested_freight_service as requested_carrier_service,
    products.requested_freight_code as requested_carrier_code,
    products.ship_to_city,
    products.ship_to_state,
    products.ship_to_postal_code,
    products.ship_to_country
from products
inner join orders
    on
        products.connection = orders.connection
        and products._dlt_parent_id = orders._dlt_id
