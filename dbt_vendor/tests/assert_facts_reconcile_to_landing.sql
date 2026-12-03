-- Reconciliation: for every day loaded into a fact, the fact must match the raw landing files
-- for that day to the row and to the cent. Returns one row per mismatched table and day,
-- so any mismatch fails `dbt build`. (Facts load incrementally, so only loaded days are compared.)
--
-- The raw dollar columns are DOUBLE. Summing 12.8M doubles in parallel is not deterministic:
-- the total drifted between ...952.01, .02 and .03 across runs. So both sides are compared as
-- exact integer cents: each raw value is rounded to the cent first, then summed as a BIGINT.
with src_sales as (
    select cast(load_date as date) as load_date, count(*) as n, sum(cast(round(SalesDollars * 100) as bigint)) as cents
    from {{ source('landing', 'sales') }} group by 1
),
fct_sales as (
    select load_date, count(*) as n, sum(cast(sales_dollars * 100 as bigint)) as cents
    from {{ ref('fct_sales') }} group by 1
),
src_purchases as (
    select cast(load_date as date) as load_date, count(*) as n, sum(cast(round(Dollars * 100) as bigint)) as cents
    from {{ source('landing', 'purchases') }} group by 1
),
fct_purchases as (
    select load_date, count(*) as n, sum(cast(purchase_dollars * 100 as bigint)) as cents
    from {{ ref('fct_purchases') }} group by 1
)
select 'sales' as table_name, f.load_date, s.n as source_rows, f.n as fact_rows, s.cents as source_cents, f.cents as fact_cents
from fct_sales f left join src_sales s using (load_date)
where s.n is distinct from f.n or s.cents is distinct from f.cents
union all
select 'purchases', f.load_date, s.n, f.n, s.cents, f.cents
from fct_purchases f left join src_purchases s using (load_date)
where s.n is distinct from f.n or s.cents is distinct from f.cents
