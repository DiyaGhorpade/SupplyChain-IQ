-- One row per (shipment, anomaly type). Thresholds live in dbt_project.yml vars.
with shipments as (
    select * from {{ ref('fct_shipments') }}
),

-- "now" for the dataset = latest shipment event, so results are reproducible on historical data
as_of as (
    select max(event_ts) as ts from {{ ref('stg_shipments') }}
),

late as (
    select
        shipment_id, supplier_id,
        'LATE_DELIVERY'::text as anomaly_type,
        delivered_at as detected_at,
        delay_hours as metric_value,
        concat('Delivered ', delay_hours, ' h after planned ETA') as detail
    from shipments
    where is_late
),

cold as (
    select
        shipment_id, supplier_id,
        'COLD_CHAIN_BREACH'::text,
        coalesce(delivered_at, created_at),
        round(max_temp_c::numeric, 2),
        concat('Peak ', round(max_temp_c::numeric, 1), ' C; ', cold_chain_excursion_readings,
               ' reading(s) above {{ var("cold_chain_max_c") }} C')
    from shipments
    where cold_chain
      and cold_chain_excursion_readings >= {{ var('cold_chain_min_readings') }}
),

weight as (
    select
        shipment_id, supplier_id,
        'WEIGHT_MISMATCH'::text,
        coalesce(delivered_at, created_at),
        weight_variance_pct,
        concat('Weighed ', weight_kg, ' kg vs ', expected_weight_kg, ' kg expected')
    from shipments
    where weight_variance_pct > {{ var('weight_variance_pct_max') }}
),

overdue as (
    select
        s.shipment_id, s.supplier_id,
        'UNDELIVERED_OVERDUE'::text,
        a.ts,
        round((extract(epoch from (a.ts - s.planned_eta)) / 3600.0)::numeric, 2),
        concat('Not delivered ', round((extract(epoch from (a.ts - s.planned_eta)) / 3600.0)::numeric, 1),
               ' h after planned ETA')
    from shipments s
    cross join as_of a
    where not s.is_delivered
      and s.planned_eta + make_interval(hours => {{ var('late_threshold_hours') }}) < a.ts
),

unioned as (
    select * from late
    union all select * from cold
    union all select * from weight
    union all select * from overdue
)

select
    md5(concat(shipment_id, '|', anomaly_type)) as anomaly_id,
    shipment_id,
    supplier_id,
    anomaly_type,
    detected_at,
    metric_value,
    detail
from unioned
