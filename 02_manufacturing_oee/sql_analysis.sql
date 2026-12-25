-- Run after databricks_notebook.py. In Databricks, use the SQL editor.

-- Q1. Which machine is the weakest, and which part of OEE is low?
SELECT machine_id, machine_type, availability, performance, quality, oee_pct
FROM portfolio.mfg_machine_oee_gold
ORDER BY oee_pct
LIMIT 3;

-- Q2. Downtime hours by shift
SELECT shift, ROUND(SUM(downtime_minutes) / 60.0, 1) AS downtime_hours
FROM portfolio.mfg_production_silver
GROUP BY shift
ORDER BY downtime_hours DESC;

-- Q3. Machines whose reject rate is above the factory average
SELECT machine_id, ROUND(100.0 * SUM(units_rejected) / SUM(units_produced), 2) AS reject_pct
FROM portfolio.mfg_production_silver
GROUP BY machine_id
HAVING SUM(units_rejected) / SUM(units_produced) >
       (SELECT SUM(units_rejected) / SUM(units_produced) FROM portfolio.mfg_production_silver)
ORDER BY reject_pct DESC;
