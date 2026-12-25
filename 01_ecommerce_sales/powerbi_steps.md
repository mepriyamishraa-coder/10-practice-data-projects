# Power BI steps: E-commerce sales and customer analysis

1. Open Power BI Desktop. Choose **Get data > Text/CSV**.
2. Load these files from `gold_data`: `ecom_monthly_gold.csv`, `ecom_sales_gold.csv`, `ecom_segments_gold.csv`.
3. In Power Query, check that dates are Date type and amounts are number type. Then choose **Close & Apply**.
4. Choose **New measure** and add each measure below. Set the format to percentage for the measures written with `%` that use DIVIDE.
5. Add three cards at the top, then the visuals.

The gold tables are already joined and summarised, so this page needs no relationships. A slicer changes only the visuals that use the same table.

## Measures

| Measure | You should get |
|---|---|
| Total Revenue | ₹77,35,223 |
| Total Orders | 3,435 |
| Average Order Value | ₹2,252 |

```dax
Total Revenue =
SUM(ecom_sales_gold[net_amount])

Total Orders =
DISTINCTCOUNT(ecom_sales_gold[order_id])

Average Order Value =
DIVIDE([Total Revenue], [Total Orders])
```

If your card shows a different number, check the column types first.

## Visuals

- Column chart: `ecom_monthly_gold[month]` and `revenue`
- Bar chart: `ecom_segments_gold[segment]` and sum of `monetary`
- Bar chart: `ecom_sales_gold[category]` and Total Revenue
- Slicer: `ecom_sales_gold[city]`
