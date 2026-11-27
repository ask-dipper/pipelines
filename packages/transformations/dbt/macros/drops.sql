{#- Drops a named job makes (ADR 0061). The job names what to drop; these
    macros work out the schemas from the namespace in DBT_NAMESPACE, so no
    relation name comes from outside. Each prints "analytics-dropped <name>"
    for each schema it drops, and nothing for one that is already gone. -#}

{% macro analytics_drop_namespace() %}
    {#- Every schema generate_schema_name gives the namespace. -#}
    {%- set namespace = env_var('DBT_NAMESPACE') -%}
    {%- for suffix in ['staging', 'intermediate', 'marts', 'seeds', 'snapshots', 'test_failures'] -%}
        {%- set schema = namespace ~ '_' ~ suffix -%}
        {%- if adapter.check_schema_exists(target.database, schema) -%}
            {%- do adapter.drop_schema(api.Relation.create(database=target.database, schema=schema)) -%}
            {{- print('analytics-dropped ' ~ schema) -}}
        {%- endif -%}
    {%- endfor -%}
{% endmacro %}
