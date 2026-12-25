# Databricks notebook source
# MAGIC %md
# MAGIC # Project 2: Factory machine performance (OEE)
# MAGIC **Practice project, sample data.** OEE = Availability x Performance x Quality. It shows how well a machine is used.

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

for name in ["mfg_machines", "mfg_production_log"]:
    save(read_raw(name).withColumn("load_time", F.current_timestamp()), f"{name}_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver

# COMMAND ----------

log = (table("mfg_production_log_bronze")
    .withColumn("log_date", clean_date("log_date"))
    .withColumn("shift", F.initcap(F.trim("shift"))))
for c in ["planned_minutes", "downtime_minutes", "units_produced", "units_rejected"]:
    log = log.withColumn(c, number(c))

good, bad = split_good_bad(log, [
    ("downtime is more than planned time", F.col("downtime_minutes") > F.col("planned_minutes")),
    ("rejected units are more than produced units", F.col("units_rejected") > F.col("units_produced")),
    ("date not valid", F.col("log_date").isNull()),
])
save(good.dropDuplicates(["log_id"]), "mfg_production_silver")
save(bad, "mfg_production_rejected")
machines = table("mfg_machines_bronze").withColumn("ideal_units_per_hour", number("ideal_units_per_hour")).drop("load_time")
save(machines, "mfg_machines_silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: OEE by machine and month
# MAGIC Important: add the minutes and units first, then divide. The average of daily percentages gives a wrong answer.

# COMMAND ----------

def add_oee(df):
    return (df
        .withColumn("availability", F.col("run_minutes") / F.col("planned_minutes"))
        .withColumn("performance", F.col("units_produced") / F.col("ideal_units"))
        .withColumn("quality", (F.col("units_produced") - F.col("units_rejected")) / F.col("units_produced"))
        .withColumn("oee_pct", F.round(F.col("availability") * F.col("performance") * F.col("quality") * 100, 1))
        .withColumn("availability", F.round(F.col("availability") * 100, 1))
        .withColumn("performance", F.round(F.col("performance") * 100, 1))
        .withColumn("quality", F.round(F.col("quality") * 100, 1)))

base = (table("mfg_production_silver").join(F.broadcast(table("mfg_machines_silver")), "machine_id")
    .withColumn("month", F.date_format("log_date", "yyyy-MM"))
    .withColumn("run_minutes", F.col("planned_minutes") - F.col("downtime_minutes"))
    .withColumn("ideal_units", F.col("run_minutes") / 60 * F.col("ideal_units_per_hour")))
sums = [F.sum(c).alias(c) for c in ["planned_minutes", "run_minutes", "downtime_minutes", "ideal_units", "units_produced", "units_rejected"]]
save(add_oee(base.groupBy("machine_id", "machine_type", "line").agg(*sums)), "mfg_machine_oee_gold")
save(add_oee(base.groupBy("month", "line").agg(*sums)), "mfg_monthly_oee_gold")
display(table("mfg_machine_oee_gold").orderBy("oee_pct"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: downtime reasons with a running percentage

# COMMAND ----------

reasons = (table("mfg_production_silver").filter("downtime_minutes > 0")
    .groupBy("downtime_reason").agg(F.sum("downtime_minutes").alias("downtime_minutes")))
total = Window.partitionBy()
running = Window.orderBy(F.desc("downtime_minutes")).rowsBetween(Window.unboundedPreceding, Window.currentRow)
reasons = (reasons
    .withColumn("share_pct", F.round(100 * F.col("downtime_minutes") / F.sum("downtime_minutes").over(total), 1))
    .withColumn("running_pct", F.round(100 * F.sum("downtime_minutes").over(running) / F.sum("downtime_minutes").over(total), 1)))
save(reasons, "mfg_downtime_reason_gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1. Which machine is the weakest, and which part of OEE is low?
# MAGIC SELECT machine_id, machine_type, availability, performance, quality, oee_pct
# MAGIC FROM portfolio.mfg_machine_oee_gold
# MAGIC ORDER BY oee_pct
# MAGIC LIMIT 3;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2. Downtime hours by shift
# MAGIC SELECT shift, ROUND(SUM(downtime_minutes) / 60.0, 1) AS downtime_hours
# MAGIC FROM portfolio.mfg_production_silver
# MAGIC GROUP BY shift
# MAGIC ORDER BY downtime_hours DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3. Machines whose reject rate is above the factory average
# MAGIC SELECT machine_id, ROUND(100.0 * SUM(units_rejected) / SUM(units_produced), 2) AS reject_pct
# MAGIC FROM portfolio.mfg_production_silver
# MAGIC GROUP BY machine_id
# MAGIC HAVING SUM(units_rejected) / SUM(units_produced) >
# MAGIC        (SELECT SUM(units_rejected) / SUM(units_produced) FROM portfolio.mfg_production_silver)
# MAGIC ORDER BY reject_pct DESC;
