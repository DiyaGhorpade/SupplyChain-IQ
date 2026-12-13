select
    event_id,
    event_ts,
    order_id,
    supplier_id,
    sku,
    quantity,
    unit_price,
    round((quantity * unit_price)::numeric, 2) as order_value,
    destination_warehouse
from {{ source('raw', 'orders') }}
