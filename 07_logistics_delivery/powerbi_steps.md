# Power BI steps: Logistics delivery tracking

1. Open Power BI Desktop. Choose **Get data > Text/CSV**.
2. Load these files from `gold_data`: `ship_route_gold.csv`, `ship_status_gold.csv`.
3. In Power Query, check that dates are Date type and amounts are number type. Then choose **Close & Apply**.
4. Choose **New measure** and add each measure below. Set the format to percentage for the measures written with `%` that use DIVIDE.
5. Add three cards at the top, then the visuals.

The gold tables are already joined and summarised, so this page needs no relationships. A slicer changes only the visuals that use the same table.

## Measures

| Measure | You should get |
|---|---|
| Delivered | 2,451 |
| On Time % | 85.5% |
| Pending and Late | 7 |

```dax
Delivered =
COUNT(ship_status_gold[delivered_date])

On Time % =
DIVIDE(CALCULATE(COUNTROWS(ship_status_gold), ship_status_gold[delivery_result] = "On time"), [Delivered])

Pending and Late =
CALCULATE(COUNTROWS(ship_status_gold), ship_status_gold[delivery_result] = "Pending and late")
```

If your card shows a different number, check the column types first.

## Visuals

- Bar chart: `ship_route_gold[route]` and `on_time_pct`, lowest first
- Bar chart: `ship_status_gold[delivery_result]` and count of `shipment_id`
- Table: pending and late shipments with `days_late`
- Slicer: `ship_status_gold[origin]`
