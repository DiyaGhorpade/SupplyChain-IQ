"""Single source of truth for the six topics: Kafka JSON -> bronze parquet -> Postgres raw tables.

Pure Python at import time (pyspark is imported lazily) so tests can use it anywhere.
"""

COMMON = [("event_id", "string"), ("event_ts", "timestamp"), ("source", "string")]

SPECIFIC = {
    "orders": [
        ("order_id", "string"), ("supplier_id", "string"), ("sku", "string"),
        ("quantity", "int"), ("unit_price", "double"), ("destination_warehouse", "string"),
    ],
    "shipments": [
        ("shipment_id", "string"), ("order_id", "string"), ("supplier_id", "string"),
        ("carrier", "string"), ("origin", "string"), ("destination", "string"),
        ("status", "string"), ("weight_kg", "double"), ("expected_weight_kg", "double"),
        ("cold_chain", "boolean"), ("planned_eta", "timestamp"),
    ],
    "carrier_events": [
        ("shipment_id", "string"), ("event_type", "string"), ("latitude", "double"),
        ("longitude", "double"), ("temperature_c", "double"), ("speed_kph", "double"),
    ],
    "inventory": [
        ("warehouse_id", "string"), ("sku", "string"), ("on_hand", "int"), ("reorder_point", "int"),
    ],
    "supplier_metrics": [
        ("supplier_id", "string"), ("quality_score", "double"),
        ("lead_time_days", "double"), ("defect_rate", "double"),
    ],
    "weather": [
        ("region", "string"), ("condition", "string"), ("severity", "int"), ("wind_kph", "double"),
    ],
}

TOPICS = list(SPECIFIC)

# Rows missing any of these are rejected during the Spark batch load.
KEY_COLUMNS = {
    "orders": ["order_id", "supplier_id"],
    "shipments": ["shipment_id", "supplier_id"],
    "carrier_events": ["shipment_id"],
    "inventory": ["warehouse_id", "sku"],
    "supplier_metrics": ["supplier_id"],
    "weather": ["region"],
}


def columns(topic, with_dt=True):
    """Ordered (name, type) pairs for the table; `dt` (partition date) is appended last."""
    cols = COMMON + SPECIFIC[topic]
    return cols + [("dt", "date")] if with_dt else list(cols)


def struct_for(topic):
    """Wire schema for from_json. Timestamps arrive as ISO-8601 strings and are cast afterwards."""
    from pyspark.sql import types as T
    m = {
        "string": T.StringType(), "int": T.IntegerType(), "double": T.DoubleType(),
        "boolean": T.BooleanType(), "timestamp": T.StringType(),
    }
    return T.StructType([T.StructField(n, m[t], True) for n, t in columns(topic, with_dt=False)])
