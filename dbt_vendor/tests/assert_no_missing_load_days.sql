-- Completeness: every landing day up to the latest loaded day must be in the fact.
-- The high-water-mark load (no run_date) only picks up days AFTER the newest loaded day, so if
-- days are loaded out of order, the days skipped in between are silently never loaded.
-- (Found while testing: loading 2024-01-01, 07-01, 10-01 and then running without a date left
-- 182 days missing, while every other test passed.) Fix with a backfill of the listed days.
{{ config(severity = 'warn') }}

with expected as (
    select 'sales' as table_name, cast(load_date as date) as load_date
    from {{ source('landing', 'sales') }}
    where cast(load_date as date) <= (select max(load_date) from {{ ref('fct_sales') }})
    group by all
    union all
    select 'purchases', cast(load_date as date)
    from {{ source('landing', 'purchases') }}
    where cast(load_date as date) <= (select max(load_date) from {{ ref('fct_purchases') }})
    group by all
),
loaded as (
    select distinct 'sales' as table_name, load_date from {{ ref('fct_sales') }}
    union all
    select distinct 'purchases', load_date from {{ ref('fct_purchases') }}
)
select e.table_name, e.load_date
from expected e
left join loaded l using (table_name, load_date)
where l.load_date is null
