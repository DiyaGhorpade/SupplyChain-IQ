import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "producers"), str(ROOT / "spark")]

from generate_events import SUPPLIERS, simulate  # noqa: E402
from schemas import TOPICS, columns  # noqa: E402

END = datetime(2026, 1, 8, tzinfo=timezone.utc)
EVENTS = list(simulate(max_events=30_000, days_back=7, seed=7, end=END))


def test_event_count_and_six_sources():
    assert len(EVENTS) == 30_000
    assert {t for t, _, _ in EVENTS} == set(TOPICS)


def test_payloads_match_table_contracts():
    for topic, _, payload in EVENTS:
        expected = {c for c, _ in columns(topic, with_dt=False)}
        assert set(payload) == expected, topic


def test_event_ids_unique():
    ids = [p["event_id"] for _, _, p in EVENTS]
    assert len(ids) == len(set(ids))


def test_deterministic_for_same_seed():
    a = [(t, k) for t, k, _ in simulate(2_000, 3, 1, END)]
    b = [(t, k) for t, k, _ in simulate(2_000, 3, 1, END)]
    assert a == b


def test_12_supplier_profiles_present():
    seen = {p["supplier_id"] for t, _, p in EVENTS if t == "shipments"}
    assert seen == set(SUPPLIERS)


def test_delivery_not_before_creation():
    created, delivered = {}, {}
    for t, _, p in EVENTS:
        if t == "shipments" and p["status"] == "created":
            created[p["shipment_id"]] = p["event_ts"]
        elif t == "shipments" and p["status"] == "delivered":
            delivered[p["shipment_id"]] = p["event_ts"]
    assert delivered
    assert all(delivered[s] >= created[s] for s in delivered)


def test_injected_anomalies_exist():
    cold = {p["shipment_id"] for t, _, p in EVENTS if t == "shipments" and p["cold_chain"]}
    excursions = [p for t, _, p in EVENTS
                  if t == "carrier_events" and p["shipment_id"] in cold and p["temperature_c"] > 8]
    assert excursions

    ships = [p for t, _, p in EVENTS if t == "shipments"]
    assert any(abs(p["weight_kg"] - p["expected_weight_kg"]) / p["expected_weight_kg"] > 0.05 for p in ships)

    late = [p for p in ships if p["status"] == "delivered" and p["event_ts"] > p["planned_eta"]]
    on_time = [p for p in ships if p["status"] == "delivered" and p["event_ts"] <= p["planned_eta"]]
    assert late and on_time
    assert 0.05 < len(late) / (len(late) + len(on_time)) < 0.5


def test_topic_mix_is_sensible():
    c = Counter(t for t, _, _ in EVENTS)
    assert c["carrier_events"] > c["shipments"] > c["orders"]
