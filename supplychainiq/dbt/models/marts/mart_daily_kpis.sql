with created as (
    select created_at::date as dt, count(*) as shipments_created
    from {{ ref('fct_shipments') }}
    where created_at is not null
    group by 1
),

delivered as (
    select
        delivered_at::date as dt,
        count(*)                           as shipments_delivered,
        count(*) filter (where is_late)    as late_deliveries,
        round(avg(delay_hours), 2)         as avg_delay_hours
    from {{ ref('fct_shipments') }}
    where is_delivered
    group by 1
),

anomalies as (
    select detected_at::date as dt, count(*) as anomalies_detected
    from {{ ref('fct_shipment_anomalies') }}
    where detected_at is not null
    group by 1
),

spine as (
    select dt from created
    union select dt from delivered
    union select dt from anomalies
)

select
    s.dt,
    coalesce(c.shipments_created, 0)    as shipments_created,
    coalesce(d.shipments_delivered, 0)  as shipments_delivered,
    coalesce(d.late_deliveries, 0)      as late_deliveries,
    round(1 - coalesce(d.late_deliveries, 0)::numeric / nullif(d.shipments_delivered, 0), 4) as on_time_rate,
    d.avg_delay_hours,
    coalesce(a.anomalies_detected, 0)   as anomalies_detected
from spine s
left join created   c on c.dt = s.dt
left join delivered d on d.dt = s.dt
left join anomalies a on a.dt = s.dt
order by s.dt
