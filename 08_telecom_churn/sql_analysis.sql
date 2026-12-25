-- Run after databricks_notebook.py. In Databricks, use the SQL editor.

-- Q1. Active customers at high risk: the team should call them
SELECT customer_id, plan, contract, complaints, usage_change_pct, risk_score
FROM portfolio.tel_customer_gold
WHERE risk_level = 'High'
ORDER BY risk_score DESC, usage_change_pct, customer_id;

-- Q2. Customers who left in each month, with a running total
SELECT DATE_FORMAT(left_date, 'yyyy-MM') AS month, COUNT(*) AS customers_left,
       SUM(COUNT(*)) OVER (ORDER BY DATE_FORMAT(left_date, 'yyyy-MM')) AS running_total
FROM portfolio.tel_customers_silver
WHERE left_date IS NOT NULL
GROUP BY DATE_FORMAT(left_date, 'yyyy-MM')
ORDER BY month;

-- Q3. Customers who never complained but still left
SELECT COUNT(*) AS customers
FROM portfolio.tel_customers_silver c
LEFT JOIN portfolio.tel_complaints_silver p ON c.customer_id = p.customer_id
WHERE p.customer_id IS NULL AND c.has_left = 1;
