# Project 5: Finance advisor portfolio and SIP tracker

**Practice project. All data is invented.** Industry: Finance advisor company. New skill here: Pivot, left anti join, collection percentage.

## Problem → Tools → Role → Result

- **Problem:** A small finance advisor company keeps client investments in different sheets. It is hard to see who missed a SIP and whose investment mix does not match their risk level.
- **Tools:** SQL, Python, PySpark, Databricks, ETL, Power BI
- **Role:** Clean the data, make one portfolio row for each client, compare it with the target, and list the missed SIP payments.
- **Result:** Advisors know which clients to call first.

**What the sample data shows:** In the sample data, 64 of 250 clients need a portfolio review, and 170 SIP installments were missed in the year.

## Speak these lines

1. "This is a practice project for a small finance advisor company, using sample data."
2. "I used pivot to show equity, debt and gold for each client, and a left anti join to find missed SIP payments."
3. "The advisor gets a clear list of clients to review and clients to call."

## A follow-up question

**Interviewer:** What is a left anti join?

**You:** "It keeps only the rows from the left table that have no match in the right table. Here it gives the installments that have no payment."

## Vocab

- **Portfolio** (निवेश का संग्रह): "The client has a balanced portfolio."
- **Installment** (किस्त): "One installment was missed."
- **Follow up** (दोबारा संपर्क करना): "I will follow up with the client."

**Memory line: Left anti join means: show me what is missing.**

Repeat it 3 times looking, 2 times without looking, then once with your own example.

## Files

- `raw_data/`: messy input files (`fin_clients.csv`, `fin_holdings.csv`, `fin_sip_payments.csv`, `fin_sip_schedule.csv`)
- `databricks_notebook.py`: the full pipeline, bronze to silver to gold. Import it into Databricks.
- `sql_analysis.sql`: three business questions with SQL answers
- `gold_data/`: the finished tables, ready for Power BI
- `powerbi_steps.md`: measures, visuals and the numbers you should get
- `practice_questions.md`: four questions for you to solve
- `dashboard_preview.png`: how the finished page can look
