# Project 7: Logistics delivery tracking

**Practice project. All data is invented.** Industry: Logistics. New skill here: Many batch files, removing repeated events, latest record with ROW_NUMBER.

## Problem → Tools → Role → Result

- **Problem:** Tracking files arrive in batches, and some events come twice. The team does not know the latest status or which routes are slow.
- **Tools:** SQL, Python, PySpark, Databricks, ETL, Power BI
- **Role:** Load all batch files, remove repeated events, find the latest status of each shipment, and calculate on-time delivery.
- **Result:** The team can see slow routes and follow up on late shipments the same day.

**What the sample data shows:** In the sample data, 85.5% of delivered shipments were on time. Chennai to Kolkata is the weakest route, with 38.3% on time.

## Speak these lines

1. "This is a practice project on delivery tracking, using sample data."
2. "I loaded batch files in PySpark, removed repeated events, and used ROW_NUMBER to get the latest status of each shipment."
3. "The report shows on-time delivery and slow routes, so the team can take action quickly."

## A follow-up question

**Interviewer:** How do you find the latest record for each id?

**You:** "I use ROW_NUMBER with PARTITION BY shipment id and ORDER BY event time descending. Then I keep only row number 1."

## Vocab

- **Shipment** (भेजा गया सामान): "The shipment is delayed."
- **Route** (रास्ता): "This route is slow."
- **Delay** (देरी): "There was a delay of two days."

**Memory line: Latest record: partition by id, order by time descending, keep row 1.**

Repeat it 3 times looking, 2 times without looking, then once with your own example.

## Files

- `raw_data/`: messy input files (`ship_events_batch1.csv`, `ship_events_batch2.csv`, `ship_shipments.csv`)
- `databricks_notebook.py`: the full pipeline, bronze to silver to gold. Import it into Databricks.
- `sql_analysis.sql`: three business questions with SQL answers
- `gold_data/`: the finished tables, ready for Power BI
- `powerbi_steps.md`: measures, visuals and the numbers you should get
- `practice_questions.md`: four questions for you to solve
- `dashboard_preview.png`: how the finished page can look
