# 10 practice data projects

All data is invented. Every project follows the same path: **raw files > bronze > silver > gold > Power BI**.

| # | Industry | Project | New skill you practise |
|---|---|---|---|
| 1 | E-commerce | E-commerce sales and customer analysis | Window functions (LAG, ROW_NUMBER), broadcast join, customer segments |
| 2 | Manufacturing | Factory machine performance (OEE) | Correct ratio calculation, running total, business KPI (OEE) |
| 3 | Education | University student performance | CASE WHEN rules, DENSE_RANK, grouping before joining |
| 4 | Share market | Share market price analysis | Moving average (ROWS BETWEEN), daily return, volatility |
| 5 | Finance advisor company | Finance advisor portfolio and SIP tracker | Pivot, left anti join, collection percentage |
| 6 | Healthcare | Hospital appointments and waiting time | Date and time functions, time difference, grouping by ranges |
| 7 | Logistics | Logistics delivery tracking | Many batch files, removing repeated events, latest record with ROW_NUMBER |
| 8 | Telecom | Telecom customer churn | Conditional aggregation, comparing two periods, rule-based risk score |
| 9 | Human resources | HR headcount and attrition | Self join, calendar table, range join |
| 10 | Hotel | Hotel occupancy and revenue | SEQUENCE and EXPLODE (one booking becomes many rows), hotel KPIs |

## How to run a project

1. Open a free Databricks workspace (Databricks Free Edition). It is for non-commercial practice, and it has a daily usage limit.
2. In Workspace, choose **Import** and import `00_setup.py`. Run it once.
3. Upload the CSV files from the project's `raw_data` folder to the volume `workspace.portfolio.raw`. Put the files directly in the volume, not in a sub-folder.
4. Import the project's `databricks_notebook.py` and choose **Run all**.
5. Follow `powerbi_steps.md`. You can start from the ready files in `gold_data`, so Power BI does not need to connect to Databricks.

Do this practice in your own free account, not in your company's workspace.

## Best order

Start with **2 (Manufacturing)**, then **1 (E-commerce)**, then **7 (Logistics)**. Learn these three deeply. Use the other seven for practice and for interviews in that industry.

## Be honest in interviews

- Say "practice project with sample data". Do not say that you did it for a company.
- Say "I built it" only after you have run it, changed something, and can explain each step without looking.
- Databricks saves tables in Delta format by default, so an interviewer may ask about Delta Lake. Do not claim it as a skill. You can say: "I have used Databricks tables, and I am still learning the details of Delta Lake."
