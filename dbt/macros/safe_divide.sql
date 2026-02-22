-- macros/safe_divide.sql
-- Null-safe division to avoid divide-by-zero errors

{% macro safe_divide(numerator, denominator, default=0) %}
    CASE
        WHEN {{ denominator }} = 0 OR {{ denominator }} IS NULL
        THEN {{ default }}
        ELSE ROUND({{ numerator }} / {{ denominator }}, 4)
    END
{% endmacro %}
