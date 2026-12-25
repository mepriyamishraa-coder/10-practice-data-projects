# Power BI steps: Factory machine performance (OEE)

1. Open Power BI Desktop. Choose **Get data > Text/CSV**.
2. Load these files from `gold_data`: `mfg_downtime_reason_gold.csv`, `mfg_machine_oee_gold.csv`, `mfg_monthly_oee_gold.csv`.
3. In Power Query, check that dates are Date type and amounts are number type. Then choose **Close & Apply**.
4. Choose **New measure** and add each measure below. Set the format to percentage for the measures written with `%` that use DIVIDE.
5. Add three cards at the top, then the visuals.

The gold tables are already joined and summarised, so this page needs no relationships. A slicer changes only the visuals that use the same table.

## Measures

| Measure | You should get |
|---|---|
| Availability % | 86.5% |
| Reject % | 2.56% |
| Downtime Hours | 2,735 |

```dax
Availability % =
DIVIDE(SUM(mfg_machine_oee_gold[run_minutes]), SUM(mfg_machine_oee_gold[planned_minutes]))

Reject % =
DIVIDE(SUM(mfg_machine_oee_gold[units_rejected]), SUM(mfg_machine_oee_gold[units_produced]))

Downtime Hours =
DIVIDE(SUM(mfg_downtime_reason_gold[downtime_minutes]), 60)
```

If your card shows a different number, check the column types first.

## Visuals

- Bar chart: `mfg_machine_oee_gold[machine_id]` and `oee_pct`
- Bar chart: `mfg_downtime_reason_gold[downtime_reason]` and `downtime_minutes`
- Line chart: `mfg_monthly_oee_gold[month]`, `oee_pct`, legend `line`
- Slicer: `mfg_machine_oee_gold[line]`
