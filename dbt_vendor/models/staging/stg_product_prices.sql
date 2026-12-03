-- Current price for each brand as of the run date, plus the date that price took effect.
-- Feeds the Type 2 snapshot (snapshots/snap_product_prices.yml).
--
-- Every price list repeats every brand, but only a few brands change between lists. Using the
-- list's date as updated_at would version every brand each time, so price_effective_date is the
-- date of the latest list in which THIS brand's price actually changed.
{%- set run_date = var('run_date', none) %}

with lists as (
    select
        cast(Brand as integer)                  as brand_id,
        trim(Description)                       as product_description,
        Size                                    as product_size,
        cast(VendorNumber as integer)           as vendor_id,
        cast(Price as decimal(12, 2))           as list_price,
        cast(PurchasePrice as decimal(12, 2))   as unit_cost,
        cast(effective_date as date)            as list_date
    from {{ source('landing', 'prices') }}
    {%- if run_date %}
    where cast(effective_date as date) <= cast('{{ run_date }}' as date)
    {%- endif %}
),

flagged as (
    select
        *,
        lag(list_price) over w is distinct from list_price
            or lag(unit_cost) over w is distinct from unit_cost  as price_changed
    from lists
    window w as (partition by brand_id order by list_date)
),

latest as (
    select * from lists where list_date = (select max(list_date) from lists)
),

changed_on as (
    select brand_id, max(list_date) as price_effective_date
    from flagged
    where price_changed
    group by brand_id
)

select
    l.brand_id,
    l.product_description,
    l.product_size,
    l.vendor_id,
    l.list_price,
    l.unit_cost,
    cast(c.price_effective_date as timestamp)   as price_effective_date
from latest l
join changed_on c using (brand_id)
