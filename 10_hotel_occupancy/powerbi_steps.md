# Power BI steps: Hotel occupancy and revenue

1. Open Power BI Desktop. Choose **Get data > Text/CSV**.
2. Load these files from `gold_data`: `hotel_channel_gold.csv`, `hotel_monthly_gold.csv`, `hotel_nights_gold.csv`.
3. In Power Query, check that dates are Date type and amounts are number type. Then choose **Close & Apply**.
4. Choose **New measure** and add each measure below. Set the format to percentage for the measures written with `%` that use DIVIDE.
5. Add three cards at the top, then the visuals.

The gold tables are already joined and summarised, so this page needs no relationships. A slicer changes only the visuals that use the same table.

## Measures

| Measure | You should get |
|---|---|
| Occupancy % | 76.5% |
| Average Daily Rate | ₹4,265 |
| RevPAR | ₹3,264 |

```dax
Occupancy % =
DIVIDE(SUM(hotel_monthly_gold[rooms_sold]), SUM(hotel_monthly_gold[rooms_available]))

Average Daily Rate =
DIVIDE(SUM(hotel_monthly_gold[revenue]), SUM(hotel_monthly_gold[rooms_sold]))

RevPAR =
DIVIDE(SUM(hotel_monthly_gold[revenue]), SUM(hotel_monthly_gold[rooms_available]))
```

If your card shows a different number, check the column types first.

## Visuals

- Column chart: `hotel_monthly_gold[month_start]` and Occupancy %
- Bar chart: `hotel_channel_gold[channel]` and `cancelled_pct`
- Column chart: `hotel_monthly_gold[room_type]` and RevPAR
- Slicer: `hotel_monthly_gold[room_type]`
