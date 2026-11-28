{#- Drops a named job makes (ADR 0061). The job names what to drop; these
    macros work out the schemas from the namespace in DBT_NAMESPACE, so no
    schema name comes from outside. Each prints "analytics-dropped <name>"
    for each schema or relation it drops, and nothing for one already gone. -#}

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

{% macro analytics_drop_model(model) %}
    {#- The relation named model in each model, seed, and snapshot schema of
        the namespace. The job checks first that no node of the project is
        called that. -#}
    {%- set namespace = env_var('DBT_NAMESPACE') -%}
    {%- for suffix in ['staging', 'intermediate', 'marts', 'seeds', 'snapshots'] -%}
        {%- set found = adapter.get_relation(database=target.database, schema=namespace ~ '_' ~ suffix, identifier=model) -%}
        {%- if found is not none -%}
            {%- do adapter.drop_relation(found) -%}
            {#- Finding the relation began a transaction; a drop of a
                relation, unlike one of a schema, does not end it. -#}
            {%- do adapter.commit() -%}
            {{- print('analytics-dropped ' ~ found.schema ~ '.' ~ found.identifier) -}}
        {%- endif -%}
    {%- endfor -%}
{% endmacro %}
