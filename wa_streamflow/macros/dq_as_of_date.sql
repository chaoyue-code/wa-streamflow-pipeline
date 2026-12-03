{#
  dq_as_of_date: the "today" used by the data quality checks.

  Defaults to today's date in Perth. Override it to simulate a later run date,
  for example to prove the staleness check fails:
      dbt test --select tag:data_quality --vars '{dq_as_of_date: "2027-03-01"}'
#}
{% macro dq_as_of_date() %}
  {%- set as_of = var('dq_as_of_date', '') -%}
  {%- if as_of -%}
    '{{ as_of }}'::date
  {%- else -%}
    convert_timezone('Australia/Perth', current_timestamp())::date
  {%- endif -%}
{% endmacro %}
