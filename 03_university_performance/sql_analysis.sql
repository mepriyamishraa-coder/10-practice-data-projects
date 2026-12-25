-- Run after databricks_notebook.py. In Databricks, use the SQL editor.

-- Q1. Top 3 ranks in every department (students with the same marks share a rank)
SELECT department, department_rank, student_id, average_marks
FROM portfolio.uni_student_gold
WHERE department_rank <= 3
ORDER BY department, department_rank, student_id;

-- Q2. Do students with low attendance get lower marks?
SELECT CASE WHEN attendance_pct < 65 THEN '1. Below 65'
            WHEN attendance_pct < 75 THEN '2. 65 to 74.9'
            WHEN attendance_pct < 85 THEN '3. 75 to 84.9'
            ELSE '4. 85 and above' END AS attendance_group,
       COUNT(*) AS students, ROUND(AVG(average_marks), 1) AS average_marks
FROM portfolio.uni_student_gold
GROUP BY 1
ORDER BY 1;

-- Q3. Students who failed 2 or more subjects
SELECT s.student_id, s.department, COUNT(*) AS failed_subjects
FROM portfolio.uni_students_silver s
JOIN portfolio.uni_marks_silver m ON s.student_id = m.student_id
WHERE m.marks < 40
GROUP BY s.student_id, s.department
HAVING COUNT(*) >= 2
ORDER BY failed_subjects DESC, s.student_id;
