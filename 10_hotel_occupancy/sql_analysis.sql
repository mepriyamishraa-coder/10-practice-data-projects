-- Run after databricks_notebook.py. In Databricks, use the SQL editor.

-- Q1. Total occupancy, ADR and RevPAR for each month
SELECT month_start, ROUND(100.0 * SUM(rooms_sold) / SUM(rooms_available), 1) AS occupancy_pct,
       ROUND(SUM(revenue) / SUM(rooms_sold), 0) AS adr, ROUND(SUM(revenue) / SUM(rooms_available), 0) AS revpar
FROM portfolio.hotel_monthly_gold
GROUP BY month_start
ORDER BY month_start;

-- Q2. Weekday or weekend: when are more rooms sold per day? (Friday and Saturday nights = weekend)
SELECT CASE WHEN DAYOFWEEK(stay_date) IN (6, 7) THEN 'Weekend' ELSE 'Weekday' END AS day_type,
       ROUND(COUNT(*) / COUNT(DISTINCT stay_date), 1) AS rooms_sold_per_day
FROM portfolio.hotel_nights_gold
GROUP BY 1
ORDER BY 1;

-- Q3. Data check: is any room sold twice on the same night? The answer should be zero rows
SELECT room_id, stay_date, COUNT(*) AS times_sold
FROM portfolio.hotel_nights_gold
GROUP BY room_id, stay_date
HAVING COUNT(*) > 1;
