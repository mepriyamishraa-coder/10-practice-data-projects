-- Run after databricks_notebook.py. In Databricks, use the SQL editor.

-- Q1. Self join: active team size of each manager
SELECT m.employee_id AS manager_id, m.department, COUNT(*) AS team_size
FROM portfolio.hr_employees_silver e
JOIN portfolio.hr_employees_silver m ON e.manager_id = m.employee_id
WHERE e.exit_date IS NULL
GROUP BY m.employee_id, m.department
ORDER BY team_size DESC, manager_id;

-- Q2. Employees who left within 1 year of joining, by department
SELECT department, COUNT(*) AS early_exits
FROM portfolio.hr_employees_silver
WHERE exit_date < ADD_MONTHS(join_date, 12)
GROUP BY department
ORDER BY early_exits DESC, department;

-- Q3. Main exit reason in each department
WITH r AS (
  SELECT department, exit_reason, COUNT(*) AS exits,
         DENSE_RANK() OVER (PARTITION BY department ORDER BY COUNT(*) DESC) AS rnk
  FROM portfolio.hr_employees_silver
  WHERE exit_date IS NOT NULL
  GROUP BY department, exit_reason
)
SELECT department, exit_reason, exits FROM r WHERE rnk = 1 ORDER BY department, exit_reason;
