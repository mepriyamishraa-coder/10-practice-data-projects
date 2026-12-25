# Power BI steps: Share market price analysis

1. Open Power BI Desktop. Choose **Get data > Text/CSV**.
2. Load these files from `gold_data`: `stock_daily_gold.csv`, `stock_summary_gold.csv`.
3. In Power Query, check that dates are Date type and amounts are number type. Then choose **Close & Apply**.
4. Choose **New measure** and add each measure below. Set the format to percentage for the measures written with `%` that use DIVIDE.
5. Add three cards at the top, then the visuals.

The gold tables are already joined and summarised, so this page needs no relationships. A slicer changes only the visuals that use the same table.

## Measures

| Measure | You should get |
|---|---|
| Average Return % | 3.7 |
| Best Return % | 82.3 |
| Stocks in Up Trend | 7 |

```dax
Average Return % =
AVERAGE(stock_summary_gold[year_return_pct])

Best Return % =
MAX(stock_summary_gold[year_return_pct])

Stocks in Up Trend =
CALCULATE(COUNTROWS(stock_summary_gold), stock_summary_gold[latest_trend] = "Up")
```

If your card shows a different number, check the column types first.

## Visuals

- Line chart: `stock_daily_gold[trade_date]`, with `close`, `avg_20_day`, `avg_50_day` (select one symbol)
- Bar chart: `stock_summary_gold[symbol]` and `year_return_pct`
- Slicer: `stock_daily_gold[symbol]`, single select
