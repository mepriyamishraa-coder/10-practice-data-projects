# Power BI steps: Finance advisor portfolio and SIP tracker

1. Open Power BI Desktop. Choose **Get data > Text/CSV**.
2. Load these files from `gold_data`: `fin_missed_sip_gold.csv`, `fin_portfolio_gold.csv`, `fin_sip_monthly_gold.csv`.
3. In Power Query, check that dates are Date type and amounts are number type. Then choose **Close & Apply**.
4. Choose **New measure** and add each measure below. Set the format to percentage for the measures written with `%` that use DIVIDE.
5. Add three cards at the top, then the visuals.

The gold tables are already joined and summarised, so this page needs no relationships. A slicer changes only the visuals that use the same table.

## Measures

| Measure | You should get |
|---|---|
| Portfolio Value | ₹17,58,80,370 |
| Return % | 9.7% |
| Clients to Review | 64 |

```dax
Portfolio Value =
SUM(fin_portfolio_gold[current_value])

Return % =
DIVIDE(SUM(fin_portfolio_gold[current_value]) - SUM(fin_portfolio_gold[invested_amount]), SUM(fin_portfolio_gold[invested_amount]))

Clients to Review =
CALCULATE(COUNTROWS(fin_portfolio_gold), fin_portfolio_gold[review_status] <> "On target")
```

If your card shows a different number, check the column types first.

## Visuals

- Column chart: `fin_sip_monthly_gold[month]` and `collection_pct`
- Bar chart: `fin_portfolio_gold[review_status]` and count of `client_id`
- Table: missed installments by client from `fin_missed_sip_gold`
- Slicer: `fin_portfolio_gold[advisor_id]`
