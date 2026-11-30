{#
  load_raw: copy new bronze JSON files from S3 into the RAW tables.

  Run with:  dbt run-operation load_raw

  This is the recurring part of snowflake/03_raw_load.sql (the one-time DDL stays there).
  Running it through dbt reuses the dbt connection, so the scheduled workflow needs only
  one set of Snowflake credentials. COPY INTO skips files it has already loaded, so
  re-running is safe. Any COPY error raises, which fails the run.
#}
{% macro load_raw() %}

  {% set loads = [
      {"table": "raw_bom_discharge", "path": "bom/discharge/"},
      {"table": "raw_dwer_sites",    "path": "dwer/sites/"},
  ] %}

  {% for l in loads %}
    {% set sql %}
      COPY INTO WA_STREAMFLOW.RAW.{{ l.table }} (raw, source_file)
      FROM (
        SELECT $1, METADATA$FILENAME
        FROM @WA_STREAMFLOW.RAW.BRONZE_STAGE/{{ l.path }}
      )
      FILE_FORMAT = (FORMAT_NAME = WA_STREAMFLOW.RAW.FF_JSON)
      PATTERN = '.*[.]json'
    {% endset %}

    {% set result = run_query(sql) %}
    {# COPY returns one row per file loaded, or a single status row when nothing is new #}
    {% set cols = result.column_names | map("lower") | list %}
    {% set n = namespace(files=0) %}
    {% if "status" in cols %}
      {% set i = cols.index("status") %}
      {% for row in result.rows %}
        {% if row[i] == "LOADED" %}{% set n.files = n.files + 1 %}{% endif %}
      {% endfor %}
    {% endif %}
    {{ log(l.table ~ ": " ~ n.files ~ " new file(s) loaded", info=True) }}
  {% endfor %}

{% endmacro %}
