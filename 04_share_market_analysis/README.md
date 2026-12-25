# Project 4: Share market price analysis

**Practice project. All data is invented.** Industry: Share market. New skill here: Moving average (ROWS BETWEEN), daily return, volatility.

## Problem → Tools → Role → Result

- **Problem:** An analyst has daily prices of many stocks, but it is hard to see the trend and the risk of each stock.
- **Tools:** SQL, Python, PySpark, Databricks, ETL, Power BI
- **Role:** Clean the prices, calculate daily return, 20-day and 50-day averages, and make one summary row for each stock.
- **Result:** The analyst can compare return, risk and trend of all stocks on one page.

**What the sample data shows:** In the invented data, GREENPOW has the highest yearly return (82.3%) and also the highest risk. DESHFIN has the lowest return (-31.7%).

## Speak these lines

1. "This is a practice project on share prices. The companies and prices are invented."
2. "I used window functions in PySpark to calculate daily return and moving averages."
3. "The report compares the return and risk of each stock in one place."

## A follow-up question

**Interviewer:** Why is the 20-day average empty for the first 19 days?

**You:** "Because we do not have 20 days of prices yet. If I show a value there, it is not a real 20-day average, so I keep it empty."

## Vocab

- **Volatility** (दाम का ऊपर-नीचे होना): "High volatility means high risk."
- **Trend** (रुझान): "The trend is going up."
- **Compare** (तुलना करना): "I compared ten stocks."

**Memory line: LAG looks back one row, moving average looks back many rows.**

Repeat it 3 times looking, 2 times without looking, then once with your own example.

## Files

- `raw_data/`: messy input files (`stock_companies.csv`, `stock_daily_prices.csv`)
- `databricks_notebook.py`: the full pipeline, bronze to silver to gold. Import it into Databricks.
- `sql_analysis.sql`: three business questions with SQL answers
- `gold_data/`: the finished tables, ready for Power BI
- `powerbi_steps.md`: measures, visuals and the numbers you should get
- `practice_questions.md`: four questions for you to solve
- `dashboard_preview.png`: how the finished page can look
