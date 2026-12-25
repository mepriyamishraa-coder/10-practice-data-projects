# Databricks notebook source
# MAGIC %md
# MAGIC # Project 10: Hotel occupancy and revenue
# MAGIC **Practice project, sample data.** Occupancy = rooms used / rooms available. ADR = average price of a sold room. RevPAR = revenue for each available room.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Setup
# MAGIC Change `RAW_PATH` or `SCHEMA` here if yours are different. Run `00_setup.py` once before this notebook.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

RAW_PATH = "/Volumes/workspace/portfolio/raw"
SCHEMA = "portfolio"

def read_raw(file_name):
    """Read a CSV with every column as text, so bad values are not lost."""
    return spark.read.option("header", True).csv(f"{RAW_PATH}/{file_name}.csv")

def save(df, table_name):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{SCHEMA}.{table_name}")

def table(table_name):
    return spark.table(f"{SCHEMA}.{table_name}")

def clean_date(column):
    """Two date formats arrive in the files. A value that fits neither becomes NULL."""
    return F.coalesce(
        F.try_to_timestamp(F.col(column), F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(F.col(column), F.lit("dd/MM/yyyy")),
    ).cast("date")

def number(column, data_type="int"):
    """try_cast gives NULL for a bad number. A normal cast can stop the notebook."""
    return F.expr(f"try_cast({column} as {data_type})")

def split_good_bad(df, rules):
    """rules = [(reason, condition that means BAD)]. Returns (good rows, rejected rows with a reason)."""
    reason = F.lit(None).cast("string")
    for text, is_bad in reversed(rules):
        reason = F.when(is_bad, F.lit(text)).otherwise(reason)
    marked = df.withColumn("reject_reason", reason)
    good = marked.filter("reject_reason is null").drop("reject_reason")
    return good, marked.filter("reject_reason is not null")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bronze

# COMMAND ----------

for name in ["hotel_rooms", "hotel_bookings"]:
    save(read_raw(name).withColumn("load_time", F.current_timestamp()), f"{name}_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver

# COMMAND ----------

b = (table("hotel_bookings_bronze").withColumn("check_in", clean_date("check_in")).withColumn("check_out", clean_date("check_out"))
    .withColumn("rate_per_night", number("rate_per_night", "double"))
    .withColumn("channel", F.initcap(F.trim("channel"))))
good, bad = split_good_bad(b, [
    ("date not valid", F.col("check_in").isNull() | F.col("check_out").isNull()),
    ("check-out is not after check-in", F.col("check_out") <= F.col("check_in")),
])
save(good.drop("load_time").dropDuplicates(["booking_id"]).withColumn("nights", F.datediff("check_out", "check_in")), "hotel_bookings_silver")
save(bad, "hotel_bookings_rejected")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: one row for each night
# MAGIC A booking of 3 nights becomes 3 rows with `sequence` and `explode`. The check-out day is not a paid night.

# COMMAND ----------

nights = (table("hotel_bookings_silver").filter("status = 'Stayed'")
    .withColumn("stay_date", F.explode(F.expr("sequence(check_in, date_sub(check_out, 1), INTERVAL 1 DAY)")))
    .join(F.broadcast(table("hotel_rooms_bronze").select("room_id", "room_type")), "room_id")
    .select("stay_date", "booking_id", "room_id", "room_type", "channel", "rate_per_night"))
save(nights, "hotel_nights_gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: monthly occupancy, ADR and RevPAR

# COMMAND ----------

rooms = table("hotel_rooms_bronze").groupBy("room_type").agg(F.count("*").alias("rooms"))
monthly = (table("hotel_nights_gold").withColumn("month_start", F.to_date(F.trunc("stay_date", "month")))
    .groupBy("month_start", "room_type").agg(F.count("*").alias("rooms_sold"), F.sum("rate_per_night").alias("revenue"))
    .join(F.broadcast(rooms), "room_type")
    .withColumn("rooms_available", F.col("rooms") * F.dayofmonth(F.last_day("month_start")))
    .withColumn("occupancy_pct", F.round(100 * F.col("rooms_sold") / F.col("rooms_available"), 1))
    .withColumn("adr", F.round(F.col("revenue") / F.col("rooms_sold"), 0))
    .withColumn("revpar", F.round(F.col("revenue") / F.col("rooms_available"), 0)))
save(monthly, "hotel_monthly_gold")

channel = (table("hotel_bookings_silver").groupBy("channel")
    .agg(F.count("*").alias("bookings"),
         F.round(100 * F.avg(F.when(F.col("status") == "Cancelled", 1).otherwise(0)), 1).alias("cancelled_pct"),
         F.sum(F.when(F.col("status") == "Stayed", F.col("nights") * F.col("rate_per_night")).otherwise(0)).alias("revenue")))
save(channel, "hotel_channel_gold")
display(table("hotel_monthly_gold").orderBy("month_start", "room_type"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1. Total occupancy, ADR and RevPAR for each month
# MAGIC SELECT month_start, ROUND(100.0 * SUM(rooms_sold) / SUM(rooms_available), 1) AS occupancy_pct,
# MAGIC        ROUND(SUM(revenue) / SUM(rooms_sold), 0) AS adr, ROUND(SUM(revenue) / SUM(rooms_available), 0) AS revpar
# MAGIC FROM portfolio.hotel_monthly_gold
# MAGIC GROUP BY month_start
# MAGIC ORDER BY month_start;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2. Weekday or weekend: when are more rooms sold per day? (Friday and Saturday nights = weekend)
# MAGIC SELECT CASE WHEN DAYOFWEEK(stay_date) IN (6, 7) THEN 'Weekend' ELSE 'Weekday' END AS day_type,
# MAGIC        ROUND(COUNT(*) / COUNT(DISTINCT stay_date), 1) AS rooms_sold_per_day
# MAGIC FROM portfolio.hotel_nights_gold
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3. Data check: is any room sold twice on the same night? The answer should be zero rows
# MAGIC SELECT room_id, stay_date, COUNT(*) AS times_sold
# MAGIC FROM portfolio.hotel_nights_gold
# MAGIC GROUP BY room_id, stay_date
# MAGIC HAVING COUNT(*) > 1;
