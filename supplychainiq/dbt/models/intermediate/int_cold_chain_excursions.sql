-- Temperature readings above the cold-chain limit, for cold-chain shipments only.
select
    e.shipment_id,
    count(*) filter (where e.temperature_c > {{ var('cold_chain_max_c') }}) as excursion_readings,
    max(e.temperature_c) as max_temp_c
from {{ ref('stg_carrier_events') }} e
join {{ ref('int_shipment_lifecycle') }} l on l.shipment_id = e.shipment_id
where l.cold_chain
group by e.shipment_id
