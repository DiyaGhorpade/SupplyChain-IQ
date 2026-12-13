select
    event_id,
    event_ts,
    shipment_id,
    event_type,
    latitude,
    longitude,
    temperature_c,
    speed_kph
from {{ source('raw', 'carrier_events') }}
