-- quality_score is a 0-100 score, defect_rate a 0-1 fraction.
select event_id, supplier_id, quality_score, defect_rate
from {{ ref('stg_supplier_metrics') }}
where quality_score not between 0 and 100
   or defect_rate not between 0 and 1
