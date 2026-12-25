# Databricks notebook source
# MAGIC %md
# MAGIC # Project 7: Logistics delivery tracking
# MAGIC **Practice project, sample data.** Tracking files arrive in batches, and some events come twice. It finds the latest status and late deliveries.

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
# MAGIC ### Bronze: load many batch files together
# MAGIC The `*` reads every batch file. `source_file` tells me which file each row came from.

# COMMAND ----------

events_raw = (spark.read.option("header", True).csv(f"{RAW_PATH}/ship_events_batch*.csv")
    .withColumn("source_file", F.element_at(F.split(F.col("_metadata.file_path"), "/"), -1))
    .withColumn("load_time", F.current_timestamp()))
save(events_raw, "ship_events_bronze")
save(read_raw("ship_shipments"), "ship_shipments_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver: the same event can be in two batches, so event_id must be unique

# COMMAND ----------

events = table("ship_events_bronze").withColumn("event_time", F.try_to_timestamp("event_time", F.lit("yyyy-MM-dd HH:mm")))
good, bad = split_good_bad(events, [("event time not valid", F.col("event_time").isNull())])
save(good.dropDuplicates(["event_id"]), "ship_events_silver")
save(bad, "ship_events_rejected")

save(table("ship_shipments_bronze").withColumn("origin", F.initcap(F.trim("origin")))
    .withColumn("ship_date", clean_date("ship_date")).withColumn("promised_days", number("promised_days"))
    .dropDuplicates(["shipment_id"])
    .withColumn("promised_date", F.expr("date_add(ship_date, promised_days)")), "ship_shipments_silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: latest status of each shipment
# MAGIC ROW_NUMBER gives 1 to the newest event, and I keep only that row.

# COMMAND ----------

REPORT_DATE = F.to_date(F.lit("2025-12-23"))
newest_first = Window.partitionBy("shipment_id").orderBy(F.desc("event_time"), F.desc("event_id"))
latest = (table("ship_events_silver").withColumn("rn", F.row_number().over(newest_first)).filter("rn = 1")
    .select("shipment_id", F.col("status").alias("latest_status"), F.col("event_time").alias("latest_time")))

shipments = (table("ship_shipments_silver").join(latest, "shipment_id", "left")
    .withColumn("delivered_date", F.when(F.col("latest_status") == "Delivered", F.to_date("latest_time")))
    .withColumn("delivery_days", F.datediff("delivered_date", "ship_date"))
    .withColumn("days_late", F.greatest(F.datediff(F.coalesce("delivered_date", REPORT_DATE), F.col("promised_date")), F.lit(0)))
    .withColumn("delivery_result",
        F.when(F.col("delivered_date").isNotNull() & (F.col("days_late") == 0), "On time")
         .when(F.col("delivered_date").isNotNull(), "Late")
         .when(F.col("days_late") > 0, "Pending and late").otherwise("Pending"))
    .withColumn("route", F.concat_ws(" to ", "origin", "destination")))
save(shipments, "ship_status_gold")

# COMMAND ----------

route = (table("ship_status_gold").filter("delivered_date is not null").groupBy("route", "origin", "destination")
    .agg(F.count("*").alias("delivered"), F.round(F.avg("delivery_days"), 1).alias("average_days"),
         F.round(100 * F.avg(F.when(F.col("delivery_result") == "On time", 1).otherwise(0)), 1).alias("on_time_pct")))
save(route, "ship_route_gold")
display(table("ship_route_gold").orderBy("on_time_pct"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1. The 5 weakest routes
# MAGIC SELECT route, delivered, average_days, on_time_pct
# MAGIC FROM portfolio.ship_route_gold
# MAGIC ORDER BY on_time_pct
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2. Pending shipments that are already late: follow up today
# MAGIC SELECT shipment_id, route, latest_status, promised_date, days_late
# MAGIC FROM portfolio.ship_status_gold
# MAGIC WHERE delivery_result = 'Pending and late'
# MAGIC ORDER BY days_late DESC, shipment_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3. How many repeated events came in the batch files?
# MAGIC SELECT COUNT(*) AS all_rows, COUNT(DISTINCT event_id) AS unique_events, COUNT(*) - COUNT(DISTINCT event_id) AS repeated_rows
# MAGIC FROM portfolio.ship_events_bronze;
