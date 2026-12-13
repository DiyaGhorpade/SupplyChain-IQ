-- One row per shipment, collapsing its created / in_transit / delivered status events.
select
    shipment_id,
    max(order_id)            as order_id,
    max(supplier_id)         as supplier_id,
    max(carrier)             as carrier,
    max(origin)              as origin,
    max(destination)         as destination,
    bool_or(cold_chain)      as cold_chain,
    max(planned_eta)         as planned_eta,
    max(weight_kg)           as weight_kg,
    max(expected_weight_kg)  as expected_weight_kg,
    min(event_ts) filter (where status = 'created')   as created_at,
    max(event_ts) filter (where status = 'delivered') as delivered_at
from {{ ref('stg_shipments') }}
group by shipment_id
