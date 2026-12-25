# Project 3: University student performance

**Practice project. All data is invented.** Industry: Education. New skill here: CASE WHEN rules, DENSE_RANK, grouping before joining.

## Problem → Tools → Role → Result

- **Problem:** A university finds weak students only after the final result, when it is too late to help them.
- **Tools:** SQL, Python, PySpark, Databricks, ETL, Power BI
- **Role:** Clean marks and attendance, join them for each student, and create a risk level using simple rules.
- **Result:** Teachers get a list of students who need help early.

**What the sample data shows:** In the sample data, 101 of 500 students are high risk. Students with attendance below 65% score 43.2 on average, and students with 85% or more score 67.9.

## Speak these lines

1. "This is a practice project for a university, using sample data."
2. "I cleaned marks and attendance, joined them for each student, and made a risk level using clear rules."
3. "It helps teachers find students who need support before the final exam."

## A follow-up question

**Interviewer:** What can go wrong if you join marks and attendance directly?

**You:** "One student has many marks rows and many attendance rows, so the join multiplies the rows. I group both tables first, and then I join them."

## Vocab

- **Attendance** (उपस्थिति): "Low attendance can reduce marks."
- **Early** (समय से पहले): "We can help students early."
- **Support** (सहायता): "Weak students need support."

**Memory line: Group first, join second.**

Repeat it 3 times looking, 2 times without looking, then once with your own example.

## Files

- `raw_data/`: messy input files (`uni_attendance.csv`, `uni_marks.csv`, `uni_students.csv`)
- `databricks_notebook.py`: the full pipeline, bronze to silver to gold. Import it into Databricks.
- `sql_analysis.sql`: three business questions with SQL answers
- `gold_data/`: the finished tables, ready for Power BI
- `powerbi_steps.md`: measures, visuals and the numbers you should get
- `practice_questions.md`: four questions for you to solve
- `dashboard_preview.png`: how the finished page can look
