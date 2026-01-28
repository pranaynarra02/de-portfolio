{% macro join_deprecated(older_relation, newer_relation, join_key) %}
    {{ return(adapter.dispatch('join_deprecated', 'dbt')(older_relation, newer_relation, join_key)) }}
{% endmacro %}

{% macro default__join_deprecated(older_relation, newer_relation, join_key) %}
    SELECT
        coalesce({{ older_relation }}.{{ join_key }}, {{ newer_relation }}.{{ join_key }}) as {{ join_key }},
        {{ older_relation }}.* except ({{ join_key }}),
        {{ newer_relation }}.* except ({{ join_key }})
    FROM {{ older_relation }}
    FULL OUTER JOIN {{ newer_relation }}
    ON {{ older_relation }}.{{ join_key }} = {{ newer_relation }}.{{ join_key }}
{% endmacro %}

{% macro bigquery__join_deprecated(older_relation, newer_relation, join_key) %}
    SELECT
        coalesce({{ older_relation }}.{{ join_key }}, {{ newer_relation }}.{{ join_key }}) as {{ join_key }},
        {{ dbt_utils.star(ref(older_relation)) }} except ({{ join_key }}),
        {{ dbt_utils.star(ref(newer_relation)) }} except ({{ join_key }})
    FROM {{ ref(older_relation) }} as {{ older_relation }}
    FULL OUTER JOIN {{ ref(newer_relation) }} as {{ newer_relation }}
    ON {{ older_relation }}.{{ join_key }} = {{ newer_relation }}.{{ join_key }}
{% endmacro %}
