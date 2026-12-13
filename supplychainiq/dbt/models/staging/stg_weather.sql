select
    event_id,
    event_ts,
    region,
    condition,
    severity,
    wind_kph
from {{ source('raw', 'weather') }}
