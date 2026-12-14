{#
    Some IPL teams changed their name over the years, and one is spelled
    two ways in the source data. This macro maps every old name to the
    current one, so each franchise appears only once in dim_team.

    A macro is a reusable piece of SQL: we write the CASE once here and
    call it for every team column, instead of repeating it six times.

    Usage:  {{ standardize_team_name('team1') }}
#}

{% macro standardize_team_name(column_name) -%}
    case {{ column_name }}
        when 'Delhi Daredevils'            then 'Delhi Capitals'
        when 'Kings XI Punjab'             then 'Punjab Kings'
        when 'Royal Challengers Bangalore' then 'Royal Challengers Bengaluru'
        when 'Rising Pune Supergiants'     then 'Rising Pune Supergiant'
        else {{ column_name }}
    end
{%- endmacro %}
