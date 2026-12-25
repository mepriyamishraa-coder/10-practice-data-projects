-- Run after databricks_notebook.py. In Databricks, use the SQL editor.

-- Q1. Top 2 products in each category by revenue
WITH product_sales AS (
  SELECT category, product_name, ROUND(SUM(net_amount), 2) AS revenue
  FROM portfolio.ecom_sales_gold
  GROUP BY category, product_name
), ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY category ORDER BY revenue DESC) AS rn
  FROM product_sales
)
SELECT category, product_name, revenue FROM ranked WHERE rn <= 2 ORDER BY category, rn;

-- Q2. How many customers are in each segment, and how much revenue do they bring?
SELECT segment, COUNT(*) AS customers, ROUND(SUM(monetary), 2) AS revenue
FROM portfolio.ecom_segments_gold
GROUP BY segment
ORDER BY revenue DESC;

-- Q3. Cancelled order percentage for each payment mode
SELECT payment_mode, COUNT(*) AS orders,
       ROUND(100.0 * SUM(CASE WHEN status = 'Cancelled' THEN 1 ELSE 0 END) / COUNT(*), 1) AS cancelled_pct
FROM portfolio.ecom_orders_silver
GROUP BY payment_mode
ORDER BY cancelled_pct DESC;
