{% macro recalculation_window(column_name) %}
    {% set period_start = var('period_start', none) %}
    {% set period_end = var('period_end', none) %}

    {% if period_start is none or period_end is none %}
        {{ exceptions.raise_compiler_error(
            "Для частичного пересчёта задайте period_start и period_end"
        ) }}
    {% endif %}

    {% if period_start >= period_end %}
        {{ exceptions.raise_compiler_error(
            "period_start должен быть меньше period_end"
        ) }}
    {% endif %}

    {{ column_name }} >= toDate('{{ period_start }}')
    AND {{ column_name }} < toDate('{{ period_end }}')
{% endmacro %}
