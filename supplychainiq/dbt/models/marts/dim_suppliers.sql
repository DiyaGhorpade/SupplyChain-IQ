-- One row per supplier profile with delivery KPIs, quality KPIs and a late-rate z-score
-- (how many standard deviations the supplier sits above the supplier average).
with shipments as (
    select
        supplier_id,
        count(*)                                  as total_shipments,
        count(*) filter (where is_delivered)      as delivered_shipments,
        count(*) filter (where is_late)           as late_shipments,
        round(avg(delay_hours) filter (where is_delivered), 2) as avg_delay_hours
    from {{ ref('fct_shipments') }}
    group by supplier_id
),

quality as (
    select
        supplier_id,
        round(avg(quality_score)::numeric, 2)   as avg_quality_score,
        round(avg(defect_rate)::numeric, 4)     as avg_defect_rate,
        round(avg(lead_time_days)::numeric, 2)  as avg_lead_time_days
    from {{ ref('stg_supplier_metrics') }}
    group by supplier_id
),

anomalies as (
    select supplier_id, count(*) as anomaly_count
    from {{ ref('fct_shipment_anomalies') }}
    group by supplier_id
),

base as (
    select
        s.supplier_id,
        s.total_shipments,
        s.delivered_shipments,
        s.late_shipments,
        s.avg_delay_hours,
        round(s.late_shipments::numeric / nullif(s.delivered_shipments, 0), 4) as late_rate,
        q.avg_quality_score,
        q.avg_defect_rate,
        q.avg_lead_time_days,
        coalesce(a.anomaly_count, 0) as anomaly_count
    from shipments s
    left join quality q on q.supplier_id = s.supplier_id
    left join anomalies a on a.supplier_id = s.supplier_id
),

scored as (
    select
        *,
        round(
            ((late_rate - avg(late_rate) over ()) / nullif(stddev_samp(late_rate) over (), 0))::numeric, 2
        ) as late_rate_zscore
    from base
)

select
    *,
    coalesce(late_rate_zscore > {{ var('supplier_zscore_threshold') }}, false) as is_anomalous_supplier
from scored
