# Power BI steps: HR headcount and attrition

1. Open Power BI Desktop. Choose **Get data > Text/CSV**.
2. Load these files from `gold_data`: `hr_department_gold.csv`, `hr_exit_reason_gold.csv`, `hr_monthly_gold.csv`.
3. In Power Query, check that dates are Date type and amounts are number type. Then choose **Close & Apply**.
4. Choose **New measure** and add each measure below. Set the format to percentage for the measures written with `%` that use DIVIDE.
5. Add three cards at the top, then the visuals.

The gold tables are already joined and summarised, so this page needs no relationships. A slicer changes only the visuals that use the same table.

## Measures

| Measure | You should get |
|---|---|
| Total Exits | 80 |
| Attrition % | 23.1% |
| Year End Headcount | 340 |

```dax
Total Exits =
SUM(hr_department_gold[exits])

Attrition % =
DIVIDE([Total Exits], (SUM(hr_department_gold[start_headcount]) + SUM(hr_department_gold[end_headcount])) / 2)

Year End Headcount =
SUM(hr_department_gold[end_headcount])
```

If your card shows a different number, check the column types first.

## Visuals

- Column chart: `hr_monthly_gold[month_start]` and `closing_headcount`
- Bar chart: `hr_department_gold[department]` and `attrition_pct`
- Bar chart: `hr_exit_reason_gold[exit_reason]` and `exits`
