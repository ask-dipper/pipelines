with children as (
    select * from {{ source('shopify_products', 'collections__rules') }}
)

select
    children.shop_id,
    children.collection_id,
    cast(children.position as bigint) as rule_position,
    children.rule_column,
    children.relation,
    children.condition,
    children.metafield_definition_id
from children
