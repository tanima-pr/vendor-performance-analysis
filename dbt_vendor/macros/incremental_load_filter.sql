{#-
    Which daily partitions a fact model loads on this run.

    - With --vars '{run_date: 2024-03-15}' (how Airflow calls it): exactly that day, even on the
      first build, so a backfill builds history one day at a time.
    - Incremental run without run_date: every day after the latest load_date already in the table
      (high-water mark).
    - First build / --full-refresh without run_date: everything.

    Facts use delete+insert keyed on load_date, so re-running a day replaces that day's rows
    instead of duplicating them.
-#}
{% macro incremental_load_filter(column='load_date') -%}
    {%- set run_date = var('run_date', none) -%}
    {%- if run_date -%}
        where {{ column }} = cast('{{ run_date }}' as date)
    {%- elif is_incremental() -%}
        where {{ column }} > (select coalesce(max({{ column }}), date '1900-01-01') from {{ this }})
    {%- endif -%}
{%- endmacro %}
