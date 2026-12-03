-- Rename, type and trim raw purchases. Grain: one receipt line.
-- A PO can receive the same item more than once, so the line key combines
-- PO, item, receiving date, quantity and dollars (verified unique across all 2.37M rows).
select
    md5(
        cast(PONumber as varchar) || '|' || InventoryId || '|' || cast(ReceivingDate as varchar)
        || '|' || cast(Quantity as varchar) || '|' || cast(Dollars as varchar)
    )                                                       as purchase_line_key,
    cast(PONumber as integer)                               as po_number,
    InventoryId                                             as inventory_id,
    cast(Store as integer)                                  as store_id,
    nullif(split_part(InventoryId, '_', 2), '')             as store_city,
    cast(Brand as integer)                                  as brand_id,
    trim(Description)                                       as product_description,
    Size                                                    as product_size,
    cast(Classification as integer)                         as classification,
    cast(VendorNumber as integer)                           as vendor_id,
    trim(VendorName)                                        as vendor_name,
    cast(PODate as date)                                    as po_date,
    cast(ReceivingDate as date)                             as receiving_date,
    cast(InvoiceDate as date)                               as invoice_date,
    cast(PayDate as date)                                   as pay_date,
    cast(Quantity as integer)                               as quantity,
    cast(PurchasePrice as decimal(12, 2))                   as unit_cost,
    cast(Dollars as decimal(14, 2))                         as purchase_dollars,
    cast(load_date as date)                                 as load_date
from {{ source('landing', 'purchases') }}
