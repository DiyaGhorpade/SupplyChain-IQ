select
    event_id,
    event_ts,
    shipment_id,
    order_id,
    supplier_id,
    carrier,
    origin,
    destination,
    status,
    weight_kg,
    expected_weight_kg,
    cold_chain,
    planned_eta
from {{ source('raw', 'shipments') }}
