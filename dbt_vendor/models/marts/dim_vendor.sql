-- One row per vendor. Two vendor numbers appear under two names in the same period
-- (e.g. 2000: SOUTHERN WINE & SPIRITS NE / SOUTHERN GLAZERS W&S OF NE), so the most
-- frequently used name is kept as the display name.
with names as (
    select vendor_id, vendor_name, count(*) as n from {{ ref('stg_purchases') }} group by all
    union all
    select vendor_id, vendor_name, count(*) as n from {{ ref('stg_sales') }} group by all
)
select
    vendor_id,
    arg_max(vendor_name, n)          as vendor_name,
    count(distinct vendor_name)      as name_variants
from (select vendor_id, vendor_name, sum(n) as n from names group by all)
group by vendor_id
