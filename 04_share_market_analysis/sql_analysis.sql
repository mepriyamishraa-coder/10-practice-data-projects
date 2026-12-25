-- Run after databricks_notebook.py. In Databricks, use the SQL editor.

-- Q1. Best and worst stock in the year
SELECT symbol, sector, year_return_pct,
       RANK() OVER (ORDER BY year_return_pct DESC) AS return_rank
FROM portfolio.stock_summary_gold
ORDER BY return_rank;

-- Q2. Days when a stock moved up (20-day average crossed above 50-day average)
WITH t AS (
  SELECT symbol, trade_date, close, trend,
         LAG(trend) OVER (PARTITION BY symbol ORDER BY trade_date) AS previous_trend
  FROM portfolio.stock_daily_gold
)
SELECT symbol, trade_date, close
FROM t
WHERE trend = 'Up' AND previous_trend = 'Down'
ORDER BY symbol, trade_date;

-- Q3. Average return and risk for each sector
SELECT sector, ROUND(AVG(year_return_pct), 1) AS average_return_pct, ROUND(AVG(volatility_pct), 2) AS average_volatility
FROM portfolio.stock_summary_gold
GROUP BY sector
ORDER BY average_return_pct DESC;
