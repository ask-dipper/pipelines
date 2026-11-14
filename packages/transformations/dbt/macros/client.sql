{#-
  Client settings from client.yaml, which the analytics-dbt wrapper passes to
  dbt as generated variables. Neither has a default: plain dbt without the
  wrapper fails instead of guessing a client's sources.
-#}

{#-
  Whether client.yaml enables a source, by its client.yaml name; a BigQuery
  connection is bigquery.<connection name>. For model SQL,
  such as a client model that reads an optional source:
  {{ config(enabled=analytics_toolkit.source_enabled('bigquery.goodday')) }}
  YAML files cannot call macros, so dbt_project.yml and the sources repeat the
  same expression inline.
-#}
{% macro source_enabled(source) %}
  {%- set known = ['ga4', 'google_ads', 'google_sheets', 'impact_radius', 'klaviyo', 'loop_returns', 'meta_ads', 'shopify_customers', 'shopify_discounts', 'shopify_inventory', 'shopify_landing_pages', 'shopify_orders', 'shopify_products', 'shopify_sessions', 'tiktok_ads'] -%}
  {%- if source not in known and not source.startswith('bigquery.') -%}
    {{ exceptions.raise_compiler_error("Unknown client.yaml source " ~ source ~ "; expected bigquery.<connection> or one of " ~ known | join(', ')) }}
  {%- endif -%}
  {{- return(source in env_var('ANALYTICS_ENABLED_SOURCES').split(',')) -}}
{% endmacro %}
