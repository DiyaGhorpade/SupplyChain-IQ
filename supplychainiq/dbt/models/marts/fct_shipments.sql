with lifecycle as (
    select * from {{ ref('int_shipment_lifecycle') }}
),

excursions as (
    select * from {{ ref('int_cold_chain_excursions') }}
),

scored as (
    select
        l.*,
        (l.delivered_at is not null) as is_delivered,
        round((extract(epoch from (l.delivered_at - l.planned_eta)) / 3600.0)::numeric, 2) as delay_hours,
        round((abs(l.weight_kg - l.expected_weight_kg) / nullif(l.expected_weight_kg, 0) * 100)::numeric, 2)
            as weight_variance_pct,
        coalesce(x.excursion_readings, 0) as cold_chain_excursion_readings,
        x.max_temp_c
    from lifecycle l
    left join excursions x on x.shipment_id = l.shipment_id
)

select
    *,
    coalesce(delay_hours > {{ var('late_threshold_hours') }}, false) as is_late
from scored
