-- Grain: one purchase-order receipt line.
select
    purchase_line_key,
    po_number,
    receiving_date,
    po_date,
    invoice_date,
    pay_date,
    store_id,
    brand_id,
    vendor_id,
    quantity,
    unit_cost,
    purchase_dollars,
    datediff('day', po_date, receiving_date)   as lead_time_days,
    load_date
from {{ ref('stg_purchases') }}
