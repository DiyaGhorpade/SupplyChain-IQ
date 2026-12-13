select
    event_id,
    event_ts,
    supplier_id,
    quality_score,
    lead_time_days,
    defect_rate
from {{ source('raw', 'supplier_metrics') }}
