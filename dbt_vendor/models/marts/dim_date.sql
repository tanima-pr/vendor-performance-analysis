-- Calendar spanning every date any fact references (PO dates start before the first receipt).
with bounds as (
    select min(d) as first_day, max(d) as last_day from (
        select min(sales_date) as d from {{ ref('stg_sales') }}
        union all select max(sales_date) from {{ ref('stg_sales') }}
        union all select min(po_date) from {{ ref('stg_purchases') }}
        union all select max(pay_date) from {{ ref('stg_purchases') }}
    )
)
select
    cast(day as date)                        as date_day,
    year(day)                                as year,
    quarter(day)                             as quarter,
    month(day)                               as month,
    monthname(day)                           as month_name,
    isodow(day)                              as iso_day_of_week,
    dayname(day)                             as day_name,
    isodow(day) in (6, 7)                    as is_weekend
from bounds, range(first_day, last_day + interval 1 day, interval 1 day) as t(day)
