-- macros/get_current_timestamp.sql
-- Cross-dialect current timestamp macro

{% macro get_current_timestamp() %}
    {%- if target.type == 'databricks' -%}
        current_timestamp()
    {%- else -%}
        now()
    {%- endif -%}
{% endmacro %}
