# Project 2: Factory machine performance (OEE)

**Practice project. All data is invented.** Industry: Manufacturing. New skill here: Correct ratio calculation, running total, business KPI (OEE).

## Problem → Tools → Role → Result

- **Problem:** A factory loses production time, but nobody knows which machine or which reason causes the most loss.
- **Tools:** SQL, Python, PySpark, Databricks, ETL, Power BI
- **Role:** Clean the production log, calculate OEE for each machine, and rank the downtime reasons.
- **Result:** The production team knows which machine to repair first and which reason to fix first.

**What the sample data shows:** In the sample data, machine M04 is the weakest with 61.8% OEE because its availability is low. Machine breakdown causes 41.8% of all downtime.

## Speak these lines

1. "This is a practice project on factory machine performance, using sample data."
2. "I calculated OEE, which means availability, performance and quality together, using PySpark, and I ranked the downtime reasons."
3. "It showed one weak machine and one main reason, so the factory knows what to fix first."

## A follow-up question

**Interviewer:** Why did you not take the average of the daily OEE?

**You:** "Because each day has different minutes and units. I add the minutes and units first, and then I divide. This gives the correct result."

## Vocab

- **Downtime** (मशीन बंद रहने का समय): "Downtime was high because of breakdowns."
- **Availability** (उपलब्धता): "Machine availability was low."
- **Breakdown** (ख़राबी): "A breakdown stopped the machine."

**Memory line: Add first, divide later.**

Repeat it 3 times looking, 2 times without looking, then once with your own example.

## Files

- `raw_data/`: messy input files (`mfg_machines.csv`, `mfg_production_log.csv`)
- `databricks_notebook.py`: the full pipeline, bronze to silver to gold. Import it into Databricks.
- `sql_analysis.sql`: three business questions with SQL answers
- `gold_data/`: the finished tables, ready for Power BI
- `powerbi_steps.md`: measures, visuals and the numbers you should get
- `practice_questions.md`: four questions for you to solve
- `dashboard_preview.png`: how the finished page can look
