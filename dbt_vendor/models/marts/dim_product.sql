-- One row per brand (product). 751 brands are sold but never purchased, so both sources feed it.
-- A few brands carry a missing or second size on some rows; the most common non-null value wins.
with rows as (
    select brand_id, product_description, product_size, classification from {{ ref('stg_sales') }}
    union all
    select brand_id, product_description, product_size, classification from {{ ref('stg_purchases') }}
),
volumes as (
    select brand_id, arg_max(volume_ml, n) as volume_ml
    from (select brand_id, volume_ml, count(*) as n from {{ ref('stg_sales') }} group by all)
    group by brand_id
),
counted as (
    select brand_id, product_description, product_size, classification, count(*) as n
    from rows group by all
)
select
    c.brand_id,
    arg_max(c.product_description, c.n)                                   as product_description,
    arg_max(c.product_size, c.n) filter (where c.product_size is not null) as product_size,
    v.volume_ml,
    arg_max(c.classification, c.n)                                        as classification
from counted c
left join volumes v using (brand_id)
group by c.brand_id, v.volume_ml
