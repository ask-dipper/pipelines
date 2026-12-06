{#-
  Ids in ``objects`` that Meta deleted: read before the latest listing of
  ``listed_table`` began, and not in it. Meta stops listing an object it
  deletes. A listing records its start in ``listings`` even when it finds
  nothing, so an account whose every object is gone marks them all deleted.
-#}
{% macro meta_ads_deleted_ids(objects, listed_table) -%}
    select objects.id
    from {{ objects }} as objects
    inner join {{ source('meta_ads_objects', 'listings') }} as listing
        on
            listing.listed_table = '{{ listed_table }}'
            and objects.updated_time < listing.listed_at
    left join {{ source('meta_ads_objects', listed_table) }} as listed
        on objects.id = listed.id
    where listed.id is null
{%- endmacro %}
