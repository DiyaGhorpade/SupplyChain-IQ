-- Latest known stock level per warehouse / SKU.
select distinct on (warehouse_id, sku)
    warehouse_id,
    sku,
    on_hand,
    reorder_point,
    event_ts as as_of,
    (on_hand < reorder_point) as below_reorder_point,
    (on_hand = 0)             as is_stockout
from {{ ref('stg_inventory') }}
order by warehouse_id, sku, event_ts desc
