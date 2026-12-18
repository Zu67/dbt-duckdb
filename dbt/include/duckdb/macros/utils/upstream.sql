{%- macro register_upstream_external_models() -%}
{% if execute %}
{% set upstream_nodes = {} %}
{% set upstream_schemas = {} %}
{% for node in selected_resources %}
  {% if node not in graph['nodes'] %}{% continue %}{% endif %}
  {% for upstream_node in graph['nodes'][node]['depends_on']['nodes'] %}
    {% if upstream_node not in upstream_nodes and upstream_node not in selected_resources %}
      {% do upstream_nodes.update({upstream_node: None}) %}
      {% set upstream = graph['nodes'].get(upstream_node) %}
      {% if upstream
         and upstream.resource_type in ('model', 'seed')
         and upstream.config.materialized=='external'
      %}
        {%- set upstream_rel = api.Relation.create(
          database=upstream['database'],
          schema=upstream['schema'],
          identifier=upstream['alias']
        ) -%}
        {%- set location = render(upstream.config.get('location', external_location(upstream_rel, upstream.config))) -%}
        {%- set rendered_options = render_write_options(upstream.config) -%}
        {#- normalize the options and infer the format and compression the files were written with -#}
        {%- do adapter.external_write_options(location, rendered_options) -%}
        {%- set format = external_read_format(upstream.config, rendered_options) -%}
        {%- set upstream_location = adapter.external_read_location(location, rendered_options) -%}
        {#- as in the external materialization: the files are read back through a glob -#}
        {%- set is_partitioned = upstream_location != location -%}
        {#- Partition types for hive_types: YAML data_type, then an existing
            view (read before it is replaced), else DuckDB's hive inference.
            Explicit hive_types in the read options are already left alone. -#}
        {%- set partition_types = none -%}
        {%- if is_partitioned -%}
          {%- set partition_types = adapter.external_yaml_partition_types(rendered_options, upstream.columns) -%}
          {%- if not partition_types -%}
            {%- set existing = load_cached_relation(upstream_rel) -%}
            {%- if existing -%}
              {%- set partition_types = adapter.external_partition_types(rendered_options, adapter.get_columns_in_relation(existing)) -%}
            {%- endif -%}
          {%- endif -%}
        {%- endif -%}
        {%- set read_function = external_read_function(upstream_location, format, upstream.config, rendered_options, none, partition_types) -%}
        {#- A model that returned no rows left a sentinel row of NULLs in these
            outputs, and its own view hides it. Here only the files can say so:
            they hold one row, and every column of it is NULL. A model whose only
            row is all NULLs writes the same files, so it reads as empty as well. -#}
        {%- set sentinel_filter = '' -%}
        {%- if format != 'parquet' or is_partitioned -%}
          {%- set column_names = run_query('describe select * from ' ~ read_function).columns[0].values() -%}
          {%- set null_columns = [] -%}
          {%- for column_name in column_names -%}
            {%- do null_columns.append('"' ~ (column_name | replace('"', '""')) ~ '" is null') -%}
          {%- endfor -%}
          {%- set row_counts_query -%}
            select count(*), count_if({{ null_columns | join(' and ') }})
            from (select * from {{ read_function }} limit 2)
          {%- endset -%}
          {%- set row_counts = run_query(row_counts_query)[0] -%}
          {%- if row_counts[0] == 1 and row_counts[1] == 1 -%}
            {%- set sentinel_filter = external_sentinel_filter(column_names) -%}
          {%- endif -%}
        {%- endif -%}
        {% if upstream_rel.schema not in upstream_schemas %}
          {% call statement('main', language='sql') -%}
            create schema if not exists {{ upstream_rel.without_identifier() }}
          {%- endcall %}
          {% do upstream_schemas.update({upstream_rel.schema: None}) %}
        {% endif %}
        {% call statement('main', language='sql') -%}
          create or replace view {{ upstream_rel }} as (
            select * from {{ read_function }}
            {{ sentinel_filter }}
          );
        {%- endcall %}
      {%- endif %}
    {% endif %}
  {% endfor %}
{% endfor %}
{% if upstream_schemas %}
  {% do adapter.commit() %}
{% endif %}
{% endif %}
{%- endmacro -%}
