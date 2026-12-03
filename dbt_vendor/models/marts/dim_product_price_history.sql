-- Type 2 price dimension: one row per brand per price period.
-- To get the price on a given day:  where day >= valid_from and day < valid_to
select
    brand_id,
    vendor_id,
    list_price,
    unit_cost,
    cast(dbt_valid_from as date)                       as valid_from,
    cast(dbt_valid_to as date)                         as valid_to,
    dbt_valid_to = cast('9999-12-31' as timestamp)     as is_current
from {{ ref('snap_product_prices') }}
