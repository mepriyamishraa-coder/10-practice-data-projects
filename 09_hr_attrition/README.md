# Project 9: HR headcount and attrition

**Practice project. All data is invented.** Industry: Human resources. New skill here: Self join, calendar table, range join.

## Problem → Tools → Role → Result

- **Problem:** HR has one employee list, but cannot quickly see the headcount of each month or why people leave.
- **Tools:** SQL, Python, PySpark, Databricks, ETL, Power BI
- **Role:** Build a small calendar table, count active employees for each month, and calculate attrition for each department.
- **Result:** HR can see which department loses the most people, and the main reasons.

**What the sample data shows:** In the sample data, Sales has the highest attrition (45.3%), and Finance the lowest (5.3%). The most common exit reason is a better offer (26 of 80 exits).

## Speak these lines

1. "This is a practice project on HR data, using sample data."
2. "I made a calendar table and joined it with employee dates to count the headcount of every month."
3. "The report shows which department has high attrition and the main reasons for leaving."

## A follow-up question

**Interviewer:** What is a self join, and where did you use it?

**You:** "A self join means joining a table with itself. Employees and managers are in the same table, so I joined it with itself to find the team size of each manager."

## Vocab

- **Attrition** (कर्मचारियों का नौकरी छोड़ना): "Attrition is high in Sales."
- **Headcount** (कर्मचारियों की संख्या): "The headcount decreased in December."
- **Resign** (इस्तीफ़ा देना): "He resigned for a better offer."

**Memory line: Employee and manager in one table means self join.**

Repeat it 3 times looking, 2 times without looking, then once with your own example.

## Files

- `raw_data/`: messy input files (`hr_employees.csv`)
- `databricks_notebook.py`: the full pipeline, bronze to silver to gold. Import it into Databricks.
- `sql_analysis.sql`: three business questions with SQL answers
- `gold_data/`: the finished tables, ready for Power BI
- `powerbi_steps.md`: measures, visuals and the numbers you should get
- `practice_questions.md`: four questions for you to solve
- `dashboard_preview.png`: how the finished page can look
