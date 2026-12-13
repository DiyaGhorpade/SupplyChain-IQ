select
    event_id,
    event_ts,
    warehouse_id,
    sku,
    on_hand,
    reorder_point
from {{ source('raw', 'inventory') }}
