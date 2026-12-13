{{ config(severity='warn') }}

-- Warn (not fail) when the dataset is too small to compare suppliers meaningfully.
select count(*) as supplier_profiles
from {{ ref('dim_suppliers') }}
having count(*) < 10
