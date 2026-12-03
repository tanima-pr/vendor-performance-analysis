-- Type 2 rules for dim_product_price_history. Returns a row for every violation:
--   1. each brand has exactly one current row
--   2. every period ends after it starts
--   3. a brand's periods do not overlap and leave no gaps (each valid_to = next valid_from)
with ordered as (
    select
        *,
        lead(valid_from) over (partition by brand_id order by valid_from) as next_valid_from
    from {{ ref('dim_product_price_history') }}
)
select brand_id, 'not exactly one current row' as problem
from ordered group by brand_id having count(*) filter (where is_current) <> 1
union all
select brand_id, 'valid_to not after valid_from'
from ordered where valid_to <= valid_from
union all
select brand_id, 'gap or overlap between periods'
from ordered where next_valid_from is not null and valid_to <> next_valid_from
