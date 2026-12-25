# Power BI steps: Hospital appointments and waiting time

1. Open Power BI Desktop. Choose **Get data > Text/CSV**.
2. Load these files from `gold_data`: `hosp_booking_gap_gold.csv`, `hosp_department_gold.csv`, `hosp_doctor_gold.csv`, `hosp_hour_gold.csv`.
3. In Power Query, check that dates are Date type and amounts are number type. Then choose **Close & Apply**.
4. Choose **New measure** and add each measure below. Set the format to percentage for the measures written with `%` that use DIVIDE.
5. Add three cards at the top, then the visuals.

The gold tables are already joined and summarised, so this page needs no relationships. A slicer changes only the visuals that use the same table.

## Measures

| Measure | You should get |
|---|---|
| Total Appointments | 6,000 |
| No-show % | 11.0% |
| Longest Hourly Wait | 38.6 |

```dax
Total Appointments =
SUM(hosp_department_gold[appointments])

No-show % =
DIVIDE(SUMX(hosp_booking_gap_gold, hosp_booking_gap_gold[appointments] * hosp_booking_gap_gold[no_show_pct]), SUM(hosp_booking_gap_gold[appointments])) / 100

Longest Hourly Wait =
MAX(hosp_hour_gold[average_wait_minutes])
```

If your card shows a different number, check the column types first.

## Visuals

- Column chart: `hosp_hour_gold[hour]` and `average_wait_minutes`
- Bar chart: `hosp_booking_gap_gold[booking_gap]` and `no_show_pct`
- Bar chart: `hosp_department_gold[department]` and `average_wait_minutes`
