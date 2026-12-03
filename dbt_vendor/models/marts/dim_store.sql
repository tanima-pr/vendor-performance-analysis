-- One row per store. City comes from the InventoryId (<store>_<CITY>_<brand>);
-- two stores have a blank city on some rows, so blanks are ignored.
with rows as (
    select store_id, store_city from {{ ref('stg_sales') }}
    union all
    select store_id, store_city from {{ ref('stg_purchases') }}
)
select
    store_id,
    arg_max(store_city, n) filter (where store_city is not null) as store_city
from (select store_id, store_city, count(*) as n from rows group by all)
group by store_id
