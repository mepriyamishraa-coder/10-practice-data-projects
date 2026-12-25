# Power BI steps: University student performance

1. Open Power BI Desktop. Choose **Get data > Text/CSV**.
2. Load these files from `gold_data`: `uni_department_gold.csv`, `uni_student_gold.csv`, `uni_subject_gold.csv`.
3. In Power Query, check that dates are Date type and amounts are number type. Then choose **Close & Apply**.
4. Choose **New measure** and add each measure below. Set the format to percentage for the measures written with `%` that use DIVIDE.
5. Add three cards at the top, then the visuals.

The gold tables are already joined and summarised, so this page needs no relationships. A slicer changes only the visuals that use the same table.

## Measures

| Measure | You should get |
|---|---|
| Students | 500 |
| Pass % | 69.8% |
| High Risk Students | 101 |

```dax
Students =
COUNTROWS(uni_student_gold)

Pass % =
DIVIDE(CALCULATE(COUNTROWS(uni_student_gold), uni_student_gold[result] = "Pass"), [Students])

High Risk Students =
CALCULATE(COUNTROWS(uni_student_gold), uni_student_gold[risk_level] = "High")
```

If your card shows a different number, check the column types first.

## Visuals

- Bar chart: `uni_subject_gold[subject]` and `fail_pct`
- Bar chart: `uni_student_gold[department]` and Pass %
- Table: high risk students with `attendance_pct` and `average_marks`
- Slicer: `uni_student_gold[year]`
