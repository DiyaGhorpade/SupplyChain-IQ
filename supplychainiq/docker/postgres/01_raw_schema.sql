-- Warehouse layout:  raw (loaded by Spark/Airflow) -> staging (dbt views) -> analytics (dbt tables)
-- raw.<t>          deduplicated history, PRIMARY KEY (event_id)
-- raw.<t>_landing  scratch table Spark appends to; truncated + upserted into raw.<t> by Airflow
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS raw.orders (
    event_id TEXT PRIMARY KEY,
    event_ts TIMESTAMP NOT NULL,
    source TEXT,
    order_id TEXT NOT NULL,
    supplier_id TEXT NOT NULL,
    sku TEXT,
    quantity INTEGER,
    unit_price DOUBLE PRECISION,
    destination_warehouse TEXT,
    dt DATE NOT NULL
);
CREATE TABLE IF NOT EXISTS raw.orders_landing (LIKE raw.orders);

CREATE TABLE IF NOT EXISTS raw.shipments (
    event_id TEXT PRIMARY KEY,
    event_ts TIMESTAMP NOT NULL,
    source TEXT,
    shipment_id TEXT NOT NULL,
    order_id TEXT,
    supplier_id TEXT NOT NULL,
    carrier TEXT,
    origin TEXT,
    destination TEXT,
    status TEXT,
    weight_kg DOUBLE PRECISION,
    expected_weight_kg DOUBLE PRECISION,
    cold_chain BOOLEAN,
    planned_eta TIMESTAMP,
    dt DATE NOT NULL
);
CREATE TABLE IF NOT EXISTS raw.shipments_landing (LIKE raw.shipments);

CREATE TABLE IF NOT EXISTS raw.carrier_events (
    event_id TEXT PRIMARY KEY,
    event_ts TIMESTAMP NOT NULL,
    source TEXT,
    shipment_id TEXT NOT NULL,
    event_type TEXT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    temperature_c DOUBLE PRECISION,
    speed_kph DOUBLE PRECISION,
    dt DATE NOT NULL
);
CREATE TABLE IF NOT EXISTS raw.carrier_events_landing (LIKE raw.carrier_events);

CREATE TABLE IF NOT EXISTS raw.inventory (
    event_id TEXT PRIMARY KEY,
    event_ts TIMESTAMP NOT NULL,
    source TEXT,
    warehouse_id TEXT NOT NULL,
    sku TEXT NOT NULL,
    on_hand INTEGER,
    reorder_point INTEGER,
    dt DATE NOT NULL
);
CREATE TABLE IF NOT EXISTS raw.inventory_landing (LIKE raw.inventory);

CREATE TABLE IF NOT EXISTS raw.supplier_metrics (
    event_id TEXT PRIMARY KEY,
    event_ts TIMESTAMP NOT NULL,
    source TEXT,
    supplier_id TEXT NOT NULL,
    quality_score DOUBLE PRECISION,
    lead_time_days DOUBLE PRECISION,
    defect_rate DOUBLE PRECISION,
    dt DATE NOT NULL
);
CREATE TABLE IF NOT EXISTS raw.supplier_metrics_landing (LIKE raw.supplier_metrics);

CREATE TABLE IF NOT EXISTS raw.weather (
    event_id TEXT PRIMARY KEY,
    event_ts TIMESTAMP NOT NULL,
    source TEXT,
    region TEXT NOT NULL,
    condition TEXT,
    severity INTEGER,
    wind_kph DOUBLE PRECISION,
    dt DATE NOT NULL
);
CREATE TABLE IF NOT EXISTS raw.weather_landing (LIKE raw.weather);
