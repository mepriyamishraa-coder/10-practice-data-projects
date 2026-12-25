-- Run after databricks_notebook.py. In Databricks, use the SQL editor.

-- Q1. Does early booking increase no-shows?
SELECT booking_gap, appointments, no_show_pct
FROM portfolio.hosp_booking_gap_gold
ORDER BY booking_gap;

-- Q2. Doctors whose average wait is higher than their department average
WITH d AS (
  SELECT doctor_id, department, average_wait_minutes,
         AVG(average_wait_minutes) OVER (PARTITION BY department) AS department_average
  FROM portfolio.hosp_doctor_gold
)
SELECT doctor_id, department, average_wait_minutes, ROUND(department_average, 1) AS department_average
FROM d
WHERE average_wait_minutes > department_average
ORDER BY department, doctor_id;

-- Q3. Patients with 2 or more no-shows: send them a reminder
SELECT patient_id, COUNT(*) AS no_shows
FROM portfolio.hosp_appointments_silver
WHERE status = 'No-show'
GROUP BY patient_id
HAVING COUNT(*) >= 2
ORDER BY no_shows DESC, patient_id;
