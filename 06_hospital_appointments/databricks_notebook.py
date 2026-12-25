# Databricks notebook source
# MAGIC %md
# MAGIC # Project 6: Hospital appointments and waiting time
# MAGIC **Practice project, sample data. No real patient data.** It shows no-shows, waiting time and busy hours.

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

for name in ["hosp_doctors", "hosp_appointments"]:
    save(read_raw(name).withColumn("load_time", F.current_timestamp()), f"{name}_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver: work with date and time

# COMMAND ----------

time_format = F.lit("yyyy-MM-dd HH:mm")
appts = (table("hosp_appointments_bronze")
    .withColumn("booked_on", clean_date("booked_on"))
    .withColumn("appointment_time", F.try_to_timestamp("appointment_time", time_format))
    .withColumn("seen_time", F.try_to_timestamp("seen_time", time_format))
    .withColumn("status", F.initcap(F.trim("status"))))
good, bad = split_good_bad(appts, [
    ("appointment time missing", F.col("appointment_time").isNull()),
    ("patient seen before the appointment time", F.col("seen_time") < F.col("appointment_time")),
])
good = (good.dropDuplicates(["appointment_id"])
    .withColumn("wait_minutes", F.expr("timestampdiff(MINUTE, appointment_time, seen_time)"))
    .withColumn("days_booked_before", F.datediff(F.to_date("appointment_time"), F.col("booked_on")))
    .withColumn("weekday", F.date_format("appointment_time", "EEE"))
    .withColumn("hour", F.hour("appointment_time")))
save(good, "hosp_appointments_silver")
save(bad, "hosp_appointments_rejected")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold

# COMMAND ----------

no_show = F.round(100 * F.avg(F.when(F.col("status") == "No-show", 1).otherwise(0)), 1).alias("no_show_pct")
avg_wait = F.round(F.avg("wait_minutes"), 1).alias("average_wait_minutes")
long_wait = F.round(100 * F.sum(F.when(F.col("wait_minutes") > 30, 1).otherwise(0)) / F.count("wait_minutes"), 1).alias("wait_over_30_pct")

full = table("hosp_appointments_silver").join(F.broadcast(table("hosp_doctors_bronze").drop("load_time")), "doctor_id")
save(full.groupBy("department").agg(F.count("*").alias("appointments"), no_show, avg_wait, long_wait), "hosp_department_gold")
save(full.groupBy("doctor_id", "department").agg(F.count("*").alias("appointments"), no_show, avg_wait), "hosp_doctor_gold")
save(full.groupBy("hour").agg(F.count("*").alias("appointments"), avg_wait), "hosp_hour_gold")

gap_group = (F.when(F.col("days_booked_before") <= 2, "1. 0-2 days").when(F.col("days_booked_before") <= 7, "2. 3-7 days")
    .when(F.col("days_booked_before") <= 14, "3. 8-14 days").otherwise("4. 15+ days"))
save(full.withColumn("booking_gap", gap_group).groupBy("booking_gap").agg(F.count("*").alias("appointments"), no_show), "hosp_booking_gap_gold")
display(table("hosp_department_gold"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1. Does early booking increase no-shows?
# MAGIC SELECT booking_gap, appointments, no_show_pct
# MAGIC FROM portfolio.hosp_booking_gap_gold
# MAGIC ORDER BY booking_gap;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2. Doctors whose average wait is higher than their department average
# MAGIC WITH d AS (
# MAGIC   SELECT doctor_id, department, average_wait_minutes,
# MAGIC          AVG(average_wait_minutes) OVER (PARTITION BY department) AS department_average
# MAGIC   FROM portfolio.hosp_doctor_gold
# MAGIC )
# MAGIC SELECT doctor_id, department, average_wait_minutes, ROUND(department_average, 1) AS department_average
# MAGIC FROM d
# MAGIC WHERE average_wait_minutes > department_average
# MAGIC ORDER BY department, doctor_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3. Patients with 2 or more no-shows: send them a reminder
# MAGIC SELECT patient_id, COUNT(*) AS no_shows
# MAGIC FROM portfolio.hosp_appointments_silver
# MAGIC WHERE status = 'No-show'
# MAGIC GROUP BY patient_id
# MAGIC HAVING COUNT(*) >= 2
# MAGIC ORDER BY no_shows DESC, patient_id;
