-- Grain: one product per store per day. Loaded one daily partition at a time (see incremental_load_filter).
{{ config(
    materialized = 'incremental',
    incremental_strategy = 'delete+insert',
    unique_key = 'load_date',
    on_schema_change = 'fail'
) }}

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
{{ incremental_load_filter() }}
