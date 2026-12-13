-- A shipment cannot be delivered before it was created.
select shipment_id, created_at, delivered_at
from {{ ref('fct_shipments') }}
where delivered_at < created_at
