-- Rename, type and trim raw sales. Grain: one product (inventory_id) per store per day.
select
    md5(InventoryId || '|' || cast(SalesDate as varchar))  as sales_key,
    InventoryId                                             as inventory_id,
    cast(Store as integer)                                  as store_id,
    nullif(split_part(InventoryId, '_', 2), '')             as store_city,
    cast(Brand as integer)                                  as brand_id,
    trim(Description)                                       as product_description,
    Size                                                    as product_size,
    try_cast(Volume as double)                              as volume_ml,   -- non-numeric volumes become null
    cast(Classification as integer)                         as classification,
    cast(VendorNo as integer)                               as vendor_id,
    trim(VendorName)                                        as vendor_name,
    cast(SalesDate as date)                                 as sales_date,
    cast(SalesQuantity as integer)                          as quantity,
    cast(SalesPrice as decimal(12, 2))                      as unit_price,
    cast(SalesDollars as decimal(14, 2))                    as sales_dollars,
    cast(ExciseTax as decimal(12, 2))                       as excise_tax,
    cast(load_date as date)                                 as load_date
from {{ source('landing', 'sales') }}
