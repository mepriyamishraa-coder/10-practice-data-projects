# Project 1: E-commerce sales and customer analysis

**Practice project. All data is invented.** Industry: E-commerce. New skill here: Window functions (LAG, ROW_NUMBER), broadcast join, customer segments.

## Problem → Tools → Role → Result

- **Problem:** An online store has order data in separate files, with repeated and broken rows. The team cannot see which products and customers bring the most money.
- **Tools:** SQL, Python, PySpark, Databricks, ETL, Power BI
- **Role:** Clean the orders, join four tables, calculate revenue, and group customers by how recently and how often they buy.
- **Result:** The team can see monthly sales, top products and loyal customers in one report.

**What the sample data shows:** In the sample data, 136 loyal customers out of 515 bring 73% of the revenue. October has the highest sales.

## Speak these lines

1. "This is a practice project on an online store, using sample data."
2. "I cleaned duplicate and broken orders in PySpark, joined orders with products and customers, and made monthly sales and customer segment tables."
3. "It showed that a small group of loyal customers brings most of the revenue, so the store should focus on keeping them."

## A follow-up question

**Interviewer:** Why did you reject bad rows before removing duplicates?

**You:** "If a bad row and a good row have the same key, removing duplicates first may keep the bad one. So I reject bad rows first."

## Vocab

- **Revenue** (कमाई): "Revenue was highest in October."
- **Loyal** (वफ़ादार): "Loyal customers buy again and again."
- **Segment** (समूह): "I divided customers into four segments."

**Memory line: Reject, remove duplicates, join, report.**

Repeat it 3 times looking, 2 times without looking, then once with your own example.

## Files

- `raw_data/`: messy input files (`ecom_customers.csv`, `ecom_order_items.csv`, `ecom_orders.csv`, `ecom_products.csv`)
- `databricks_notebook.py`: the full pipeline, bronze to silver to gold. Import it into Databricks.
- `sql_analysis.sql`: three business questions with SQL answers
- `gold_data/`: the finished tables, ready for Power BI
- `powerbi_steps.md`: measures, visuals and the numbers you should get
- `practice_questions.md`: four questions for you to solve
- `dashboard_preview.png`: how the finished page can look
