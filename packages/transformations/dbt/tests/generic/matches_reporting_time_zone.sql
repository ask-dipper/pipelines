{% test matches_reporting_time_zone(model, column_name) %}
{#- A report's day is in its source's zone, such as a Shopify shop's or a
    GA4 property's, while order_date is the reporting zone's. When the two
    zones differ, the same moment falls on different days, so joins on date
    between them misattribute. -#}
select distinct {{ column_name }}
from {{ model }}
where {{ column_name }} <> '{{ reporting_time_zone() }}'
{% endtest %}
