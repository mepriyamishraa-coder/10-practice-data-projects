-- Run after databricks_notebook.py. In Databricks, use the SQL editor.

-- Q1. The 5 weakest routes
SELECT route, delivered, average_days, on_time_pct
FROM portfolio.ship_route_gold
ORDER BY on_time_pct
LIMIT 5;

-- Q2. Pending shipments that are already late: follow up today
SELECT shipment_id, route, latest_status, promised_date, days_late
FROM portfolio.ship_status_gold
WHERE delivery_result = 'Pending and late'
ORDER BY days_late DESC, shipment_id;

-- Q3. How many repeated events came in the batch files?
SELECT COUNT(*) AS all_rows, COUNT(DISTINCT event_id) AS unique_events, COUNT(*) - COUNT(DISTINCT event_id) AS repeated_rows
FROM portfolio.ship_events_bronze;
