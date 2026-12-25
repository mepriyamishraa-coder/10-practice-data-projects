# Project 8: Telecom customer churn

**Practice project. All data is invented.** Industry: Telecom. New skill here: Conditional aggregation, comparing two periods, rule-based risk score.

## Problem → Tools → Role → Result

- **Problem:** Customers are leaving a telecom company, and the team learns about it only after they have left.
- **Tools:** SQL, Python, PySpark, Databricks, ETL, Power BI
- **Role:** Combine contract, usage and complaint data for each customer, and create a simple risk score.
- **Result:** The team gets a list of active customers who may leave, so they can call them early.

**What the sample data shows:** In the sample data, 18.3% of customers left. Monthly contract customers leave most (23.5%), yearly least (7.5%). 85 active customers are at high risk.

## Speak these lines

1. "This is a practice project on telecom customer churn, using sample data."
2. "I joined contract, usage and complaint data, compared recent usage with old usage, and made a simple risk score."
3. "The team can call high risk customers before they leave."

## A follow-up question

**Interviewer:** Is this a machine learning model?

**You:** "No. It uses simple rules, so everyone can understand the reason for each score. A machine learning model can be a next step."

## Vocab

- **Churn** (ग्राहकों का छोड़कर जाना): "Churn is high for monthly customers."
- **Complaint** (शिकायत): "She made two complaints."
- **Retain** (बनाए रखना): "We want to retain our customers."

**Memory line: Less usage plus more complaints means high risk.**

Repeat it 3 times looking, 2 times without looking, then once with your own example.

## Files

- `raw_data/`: messy input files (`tel_complaints.csv`, `tel_customers.csv`, `tel_usage.csv`)
- `databricks_notebook.py`: the full pipeline, bronze to silver to gold. Import it into Databricks.
- `sql_analysis.sql`: three business questions with SQL answers
- `gold_data/`: the finished tables, ready for Power BI
- `powerbi_steps.md`: measures, visuals and the numbers you should get
- `practice_questions.md`: four questions for you to solve
- `dashboard_preview.png`: how the finished page can look
