{#
    By default dbt would name our schemas "public_staging" and "public_gold"
    (target schema + custom schema). This macro overrides that behaviour so
    the schemas are simply called "staging" and "gold".
#}

{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
