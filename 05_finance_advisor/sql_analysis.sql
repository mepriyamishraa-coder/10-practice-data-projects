-- Run after databricks_notebook.py. In Databricks, use the SQL editor.

-- Q1. How many clients need a review in each risk profile?
SELECT risk_profile, review_status, COUNT(*) AS clients
FROM portfolio.fin_portfolio_gold
GROUP BY risk_profile, review_status
ORDER BY risk_profile, clients DESC;

-- Q2. Clients who missed 3 or more SIP installments: call them first
SELECT client_id, advisor_id, COUNT(*) AS missed_installments, SUM(sip_amount) AS missed_amount
FROM portfolio.fin_missed_sip_gold
GROUP BY client_id, advisor_id
HAVING COUNT(*) >= 3
ORDER BY missed_installments DESC, missed_amount DESC, client_id;

-- Q3. Portfolio value handled by each advisor, with share of total
SELECT advisor_id, COUNT(*) AS clients, ROUND(SUM(current_value), 0) AS portfolio_value,
       ROUND(100 * SUM(current_value) / SUM(SUM(current_value)) OVER (), 1) AS share_pct
FROM portfolio.fin_portfolio_gold
GROUP BY advisor_id
ORDER BY portfolio_value DESC;
