-- Run with: make psql   (then \i or paste)

-- Anomalies by type
SELECT anomaly_type, count(*) FROM analytics.fct_shipment_anomalies GROUP BY 1 ORDER BY 2 DESC;

-- Supplier league table, worst first
SELECT supplier_id, total_shipments, late_rate, late_rate_zscore, anomaly_count, is_anomalous_supplier
FROM analytics.dim_suppliers
ORDER BY late_rate DESC;

-- Daily on-time rate
SELECT dt, shipments_delivered, on_time_rate, anomalies_detected
FROM analytics.mart_daily_kpis ORDER BY dt;

-- SKUs below reorder point
SELECT warehouse_id, sku, on_hand, reorder_point
FROM analytics.fct_inventory_status WHERE below_reorder_point ORDER BY on_hand LIMIT 20;
