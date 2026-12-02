-- Grain: one product per store per day.
select
    sales_key,
    sales_date,
    store_id,
    brand_id,
    vendor_id,
    quantity,
    unit_price,
    sales_dollars,
    excise_tax,
    load_date
from {{ ref('stg_sales') }}
