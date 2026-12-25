# Power BI steps: Telecom customer churn

1. Open Power BI Desktop. Choose **Get data > Text/CSV**.
2. Load these files from `gold_data`: `tel_complaint_gold.csv`, `tel_contract_gold.csv`, `tel_customer_gold.csv`.
3. In Power Query, check that dates are Date type and amounts are number type. Then choose **Close & Apply**.
4. Choose **New measure** and add each measure below. Set the format to percentage for the measures written with `%` that use DIVIDE.
5. Add three cards at the top, then the visuals.

The gold tables are already joined and summarised, so this page needs no relationships. A slicer changes only the visuals that use the same table.

## Measures

| Measure | You should get |
|---|---|
| Customers | 1,500 |
| Churn % | 18.3% |
| High Risk Customers | 85 |

```dax
Customers =
COUNTROWS(tel_customer_gold)

Churn % =
DIVIDE(SUM(tel_customer_gold[has_left]), [Customers])

High Risk Customers =
CALCULATE(COUNTROWS(tel_customer_gold), tel_customer_gold[risk_level] = "High")
```

If your card shows a different number, check the column types first.

## Visuals

- Bar chart: `tel_contract_gold[contract]` and `churn_pct`
- Column chart: `tel_complaint_gold[complaint_group]` and `churn_pct`
- Table: high risk customers with `risk_score`
- Slicer: `tel_customer_gold[plan]`
