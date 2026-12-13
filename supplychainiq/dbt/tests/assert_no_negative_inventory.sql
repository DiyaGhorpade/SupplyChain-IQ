select event_id, warehouse_id, sku, on_hand
from {{ ref('stg_inventory') }}
where on_hand < 0 or reorder_point < 0
