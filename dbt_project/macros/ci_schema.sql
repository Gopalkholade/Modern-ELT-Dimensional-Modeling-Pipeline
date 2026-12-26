{% macro create_ci_schema(schema_name) %}
    {% set db = target.database %}
    {% set sql %}
        create schema if not exists {{ db }}.{{ schema_name }}
    {% endset %}
    {% do log("Ensuring CI schema exists: " ~ db ~ "." ~ schema_name, info=True) %}
    {% do run_query(sql) %}
{% endmacro %}

{% macro drop_ci_schema(schema_name) %}
    {% set db = target.database %}
    {% set sql %}
        drop schema if exists {{ db }}.{{ schema_name }} cascade
    {% endset %}
    {% do log("Dropping CI schema: " ~ db ~ "." ~ schema_name, info=True) %}
    {% do run_query(sql) %}
{% endmacro %}
