"""Synthetic supply-chain event generator -> Kafka.

Simulates 6 independent data sources (one Kafka topic each):
  orders            ERP purchase orders
  shipments         TMS shipment status records (created / in_transit / delivered)
  carrier_events    GPS + temperature telemetry from carriers
  inventory         WMS stock levels
  supplier_metrics  supplier quality feed
  weather           regional weather feed

`simulate()` is pure (no Kafka), seeded and deterministic, so it can be unit-tested
and used with --dry-run. Anomalies are injected on purpose so the dbt layer has
something real to detect: late deliveries (each supplier has its own late rate),
cold-chain temperature excursions and weight mismatches.
"""
import argparse
import heapq
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

SUPPLIERS = [f"SUP-{i:03d}" for i in range(1, 13)]  # 12 supplier profiles
CARRIERS = ["DHL", "FedEx", "Maersk", "BlueDart", "UPS", "DB Schenker"]
LOCATIONS = {
    "Shanghai": (31.23, 121.47), "Mumbai": (19.07, 72.87), "Rotterdam": (51.92, 4.48),
    "Hamburg": (53.55, 9.99), "Singapore": (1.35, 103.82), "Chicago": (41.88, -87.63),
    "Dubai": (25.20, 55.27),
}
WAREHOUSES = ["WH-BLR", "WH-FRA", "WH-ORD", "WH-SIN"]
SKUS = [f"SKU-{i:04d}" for i in range(1, 51)]
CONDITIONS = ["clear", "rain", "storm", "fog", "snow", "heatwave"]
SOURCES = {
    "orders": "erp", "shipments": "tms", "carrier_events": "carrier_telemetry",
    "inventory": "wms", "supplier_metrics": "supplier_portal", "weather": "weather_api",
}


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def simulate(max_events=0, days_back=7, seed=42, end=None):
    """Yield (topic, key, payload).

    max_events > 0: finite run whose event timestamps are spread evenly over the
                    `days_back` days ending at `end` (default: now).
    max_events = 0: endless run on the real clock.
    """
    rng = random.Random(seed)
    uid = lambda bits: f"{rng.getrandbits(bits):0{bits // 4}x}"  # noqa: E731 - seeded ids
    delay_p = {s: rng.uniform(0.03, 0.35) for s in SUPPLIERS}
    end = end or datetime.now(timezone.utc)
    clock = end - timedelta(days=days_back) if max_events else end
    step = timedelta(seconds=days_back * 86400 / max_events) if max_events else None
    active, heap, sent = {}, [], 0

    def shipment_payload(s, status):
        return {
            "shipment_id": s["id"], "order_id": s["order_id"], "supplier_id": s["supplier"],
            "carrier": s["carrier"], "origin": s["origin"], "destination": s["dest"],
            "status": status, "weight_kg": s["weight"], "expected_weight_kg": s["exp_weight"],
            "cold_chain": s["cold"], "planned_eta": iso(s["planned_eta"]),
        }

    def telemetry(s, etype, progress):
        (la1, lo1), (la2, lo2) = LOCATIONS[s["origin"]], LOCATIONS[s["dest"]]
        if s["cold"]:
            temp = rng.uniform(9, 14) if s["temp_fault"] and progress > 0.4 else rng.gauss(4, 1.2)
        else:
            temp = rng.gauss(20, 3)
        return {
            "shipment_id": s["id"], "event_type": etype,
            "latitude": round(la1 + (la2 - la1) * progress, 5),
            "longitude": round(lo1 + (lo2 - lo1) * progress, 5),
            "temperature_c": round(temp, 2), "speed_kph": round(rng.uniform(20, 90), 1),
        }

    def records():
        out = []
        # deliveries whose arrival time has passed
        while heap and heap[0][0] <= clock:
            _, sid = heapq.heappop(heap)
            s = active.pop(sid)
            arrived = iso(s["arrival"])
            tele = telemetry(s, "delivered", 1.0)
            tele["event_ts"] = arrived
            ship = shipment_payload(s, "delivered")
            ship["event_ts"] = arrived
            out.append(("carrier_events", sid, tele))
            out.append(("shipments", sid, ship))
        r = rng.random()
        if r < 0.10:
            sup = rng.choice(SUPPLIERS)
            origin, dest = rng.sample(list(LOCATIONS), 2)
            transit_h = rng.uniform(24, 240)
            late = rng.random() < delay_p[sup]
            # on-time shipments never arrive after their planned ETA; late ones overrun it by 15-80%
            actual_h = transit_h * (rng.uniform(1.15, 1.8) if late else rng.uniform(0.85, 1.0))
            exp_w = round(rng.uniform(50, 5000), 1)
            bad_w = rng.random() < 0.03
            s = {
                "id": f"SHP-{uid(48)}", "order_id": f"ORD-{uid(48)}",
                "supplier": sup, "carrier": rng.choice(CARRIERS), "origin": origin, "dest": dest,
                "cold": rng.random() < 0.25, "temp_fault": rng.random() < 0.03, "late": late,
                "created": clock, "planned_eta": clock + timedelta(hours=transit_h),
                "arrival": clock + timedelta(hours=actual_h), "exp_weight": exp_w,
                "weight": round(exp_w * (rng.uniform(1.12, 1.3) if bad_w else rng.uniform(0.99, 1.01)), 1),
            }
            active[s["id"]] = s
            heapq.heappush(heap, (s["arrival"], s["id"]))
            out.append(("orders", s["order_id"], {
                "order_id": s["order_id"], "supplier_id": sup, "sku": rng.choice(SKUS),
                "quantity": rng.randint(10, 2000), "unit_price": round(rng.uniform(2, 250), 2),
                "destination_warehouse": rng.choice(WAREHOUSES)}))
            out.append(("shipments", s["id"], shipment_payload(s, "created")))
        elif r < 0.65:
            if active:
                s = active[rng.choice(list(active))]
                total = (s["arrival"] - s["created"]).total_seconds()
                prog = min(1.0, max(0.0, (clock - s["created"]).total_seconds() / total))
                etype = "delayed" if s["late"] and prog > 0.6 and rng.random() < 0.2 else "in_transit"
                out.append(("carrier_events", s["id"], telemetry(s, etype, prog)))
                if rng.random() < 0.05:
                    out.append(("shipments", s["id"], shipment_payload(s, "in_transit")))
        elif r < 0.80:
            wh, sku = rng.choice(WAREHOUSES), rng.choice(SKUS)
            out.append(("inventory", f"{wh}:{sku}", {
                "warehouse_id": wh, "sku": sku, "on_hand": rng.randint(0, 3000),
                "reorder_point": rng.randint(100, 600)}))
        elif r < 0.83:
            sup = rng.choice(SUPPLIERS)
            out.append(("supplier_metrics", sup, {
                "supplier_id": sup, "quality_score": round(rng.uniform(60, 100), 1),
                "lead_time_days": round(rng.uniform(3, 20), 1),
                "defect_rate": round(rng.uniform(0, 0.08), 4)}))
        elif r < 0.88:
            reg = rng.choice(list(LOCATIONS))
            out.append(("weather", reg, {
                "region": reg, "condition": rng.choice(CONDITIONS),
                "severity": rng.randint(0, 5), "wind_kph": round(rng.uniform(0, 90), 1)}))
        return out

    while not max_events or sent < max_events:
        for topic, key, payload in records():
            clock = clock + step if step else datetime.now(timezone.utc)
            payload["event_id"] = uid(128)
            payload.setdefault("event_ts", iso(clock))
            payload["source"] = SOURCES[topic]
            yield topic, key, payload
            sent += 1
            if max_events and sent >= max_events:
                return


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"))
    p.add_argument("--max-events", type=int, default=100_000, help="0 = run forever in real time")
    p.add_argument("--days-back", type=int, default=7, help="spread a finite run over N past days")
    p.add_argument("--rate", type=float, default=0, help="events/sec throttle (0 = as fast as possible)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending")
    a = p.parse_args()

    events = simulate(a.max_events, a.days_back, a.seed)
    if a.dry_run:
        for topic, key, payload in events:
            print(topic, json.dumps(payload))
        return

    from kafka import KafkaProducer
    from kafka.errors import NoBrokersAvailable
    producer = None
    for _ in range(30):
        try:
            producer = KafkaProducer(
                bootstrap_servers=a.bootstrap, acks=1, linger_ms=20,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode())
            break
        except NoBrokersAvailable:
            print("waiting for Kafka...", file=sys.stderr)
            time.sleep(2)
    if producer is None:
        sys.exit("could not reach Kafka at " + a.bootstrap)

    n = 0
    for topic, key, payload in events:
        producer.send(topic, key=key, value=payload)
        n += 1
        if a.rate:
            time.sleep(1 / a.rate)
        if n % 10_000 == 0:
            print(f"sent {n} events")
    producer.flush()
    print(f"done: {n} events sent")


if __name__ == "__main__":
    main()
