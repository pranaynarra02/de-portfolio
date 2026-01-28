{% macro get_pivot_values(column, values) %}
    {{ return(adapter.dispatch('get_pivot_values', 'dbt')(column, values)) }}
{% endmacro %}

{% macro default__get_pivot_values(column, values) %}
    {% for value in values %}
        SUM(CASE WHEN {{ column }} = '{{ value }}' THEN 1 ELSE 0 END) AS {{ column }}_{{ value | replace(' ', '_') | replace('-', '_') | upper }}
        {% if not loop.last %},{% endif %}
    {% endfor %}
{% endmacro %}

-- Example usage:
-- {{ get_pivot_values('customer_segment', ['Champions', 'Loyal', 'At Risk']) }}
-- Generates:
-- SUM(CASE WHEN customer_segment = 'Champions' THEN 1 ELSE 0 END) AS customer_segment_CHAMPIONS,
-- SUM(CASE WHEN customer_segment = 'Loyal' THEN 1 ELSE 0 END) AS customer_segment_LOYAL,
-- SUM(CASE WHEN customer_segment = 'At Risk' THEN 1 ELSE 0 END) AS customer_segment_AT_RISK
