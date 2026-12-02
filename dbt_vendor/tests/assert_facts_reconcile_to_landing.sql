-- Reconciliation: every fact must match the raw landing files to the row and to the cent.
-- Returns one row per mismatched table, so any mismatch fails `dbt build`.
--
-- The raw dollar columns are DOUBLE. Summing 12.8M doubles in parallel is not deterministic:
-- the total drifted between ...952.01, .02 and .03 across runs. So both sides are compared as
-- exact integer cents: each raw value is rounded to the cent first, then summed as a BIGINT.
with checks as (
    select
        'sales' as table_name,
        (select count(*) from {{ source('landing', 'sales') }})                               as source_rows,
        (select count(*) from {{ ref('fct_sales') }})                                         as fact_rows,
        (select sum(cast(round(SalesDollars * 100) as bigint)) from {{ source('landing', 'sales') }}) as source_cents,
        (select sum(cast(sales_dollars * 100 as bigint)) from {{ ref('fct_sales') }})          as fact_cents
    union all
    select
        'purchases',
        (select count(*) from {{ source('landing', 'purchases') }}),
        (select count(*) from {{ ref('fct_purchases') }}),
        (select sum(cast(round(Dollars * 100) as bigint)) from {{ source('landing', 'purchases') }}),
        (select sum(cast(purchase_dollars * 100 as bigint)) from {{ ref('fct_purchases') }})
)
select *
from checks
where source_rows <> fact_rows
   or source_cents <> fact_cents
