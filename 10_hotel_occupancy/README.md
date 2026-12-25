# Project 10: Hotel occupancy and revenue

**Practice project. All data is invented.** Industry: Hotel. New skill here: SEQUENCE and EXPLODE (one booking becomes many rows), hotel KPIs.

## Problem → Tools → Role → Result

- **Problem:** A hotel has only check-in and check-out dates, so it cannot see how many rooms were full on each night.
- **Tools:** SQL, Python, PySpark, Databricks, ETL, Power BI
- **Role:** Turn each booking into one row for each night, then calculate occupancy, average price and revenue for each room.
- **Result:** The manager can see busy and quiet months and plan prices and offers.

**What the sample data shows:** In the sample data, the average occupancy of the year is 76.5%. June is one of the quietest months at 61.0%. Travel app bookings are cancelled most (19.4%).

## Speak these lines

1. "This is a practice project on hotel bookings, using sample data."
2. "I used sequence and explode in PySpark to change one booking into one row for each night."
3. "The report shows occupancy and revenue by month, so the manager can plan prices and offers."

## A follow-up question

**Interviewer:** What does explode do?

**You:** "Explode takes a list inside one row and makes one row for each item. A booking of three nights becomes three rows."

## Vocab

- **Occupancy** (कमरों का भरा होना): "Occupancy was low in June."
- **Available** (उपलब्ध): "Ten rooms are available."
- **Season** (मौसम / सीज़न): "Winter is our busy season."

**Memory line: One booking, many nights: use explode.**

Repeat it 3 times looking, 2 times without looking, then once with your own example.

## Files

- `raw_data/`: messy input files (`hotel_bookings.csv`, `hotel_rooms.csv`)
- `databricks_notebook.py`: the full pipeline, bronze to silver to gold. Import it into Databricks.
- `sql_analysis.sql`: three business questions with SQL answers
- `gold_data/`: the finished tables, ready for Power BI
- `powerbi_steps.md`: measures, visuals and the numbers you should get
- `practice_questions.md`: four questions for you to solve
- `dashboard_preview.png`: how the finished page can look
