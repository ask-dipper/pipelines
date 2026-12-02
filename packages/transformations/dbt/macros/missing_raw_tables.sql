{#- The toolkit's raw tables that have not loaded yet, for dbt_build: a source
    turned on before its first load, or a table its loader has not created.
    Only sources of the toolkit's own staging are checked, so a client's own
    sources still fail the build when missing. Prints
    "analytics-missing-raw source:<source>.<table>" for each missing table,
    then "analytics-skipped-model <unique_id>" for each toolkit model built on
    one, which the build leaves out. Prints nothing when every table is there.
    A source marked meta.connections (ADR 0067) is checked in each enabled
    connection's raw_<source>_<name>, and its table is missing only when no
    connection has it: union_connections() leaves the others out. -#}

{% macro analytics_missing_raw_tables() %}
    {%- if not execute -%}{{ return('') }}{%- endif -%}
    {#- run-operation runs no on-run-start hook; attach the local raw files
        the way a build does first. -#}
    {%- do attach_raw_files() -%}
    {%- set missing = [] -%}
    {%- for source in graph.sources.values() if source.package_name == 'analytics_toolkit' -%}
        {%- set found = analytics_raw_table_found(source) -%}
        {%- if not found -%}
            {%- do missing.append(source.unique_id) -%}
            {{- print('analytics-missing-raw source:' ~ source.source_name ~ '.' ~ source.name) -}}
        {%- endif -%}
    {%- endfor -%}
    {%- if not missing -%}{{ return('') }}{%- endif -%}
    {%- set children = {} -%}
    {%- for node in graph.nodes.values() if node.package_name == 'analytics_toolkit' -%}
        {%- for parent in node.depends_on.nodes -%}
            {%- do children.setdefault(parent, []).append(node.unique_id) -%}
        {%- endfor -%}
    {%- endfor -%}
    {#- Walk downstream; appended ids extend the loop. -#}
    {%- set queue = missing | list -%}
    {%- set seen = {} -%}
    {%- for unique_id in queue if unique_id not in seen -%}
        {%- do seen.update({unique_id: true}) -%}
        {%- if unique_id.startswith('model.') -%}
            {{- print('analytics-skipped-model ' ~ unique_id) -}}
        {%- endif -%}
        {%- do queue.extend(children.get(unique_id, [])) -%}
    {%- endfor -%}
{% endmacro %}

{#- Whether source's raw table exists: in its own relation, or for a source
    marked meta.connections, in any enabled connection's. -#}
{% macro analytics_raw_table_found(source) %}
    {%- set base = api.Relation.create(database=source.database, schema=source.schema, identifier=source.identifier) -%}
    {%- set relations = [base] -%}
    {%- if source.meta.get('connections') -%}
        {%- set relations = [] -%}
        {%- for name in enabled_connections(source.source_name) -%}
            {%- do relations.append(connection_relation(source.source_name, base, name)) -%}
        {%- endfor -%}
    {%- endif -%}
    {%- for relation in relations -%}
        {%- if adapter.get_relation(database=relation.database, schema=relation.schema, identifier=relation.identifier) is not none -%}
            {{- return(true) -}}
        {%- endif -%}
    {%- endfor -%}
    {{- return(false) -}}
{% endmacro %}
