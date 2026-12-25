# Databricks notebook source
# MAGIC %md
# MAGIC # Project 8: Telecom customer churn
# MAGIC **Practice project, sample data.** Churn means customers leaving the company. It finds why they leave and who may leave next.
# MAGIC The risk score uses simple rules. It is not a machine learning model.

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

for name in ["tel_customers", "tel_usage", "tel_complaints"]:
    save(read_raw(name).withColumn("load_time", F.current_timestamp()), f"{name}_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver

# COMMAND ----------

save(table("tel_customers_bronze").withColumn("contract", F.initcap(F.trim("contract")))
    .withColumn("join_date", clean_date("join_date")).withColumn("left_date", clean_date("left_date"))
    .withColumn("has_left", F.when(F.col("left_date").isNotNull(), 1).otherwise(0))
    .drop("load_time").dropDuplicates(["customer_id"]), "tel_customers_silver")

usage = table("tel_usage_bronze").withColumn("data_gb", number("data_gb", "double")).withColumn("bill_amount", number("bill_amount", "double"))
good, bad = split_good_bad(usage, [
    ("customer id missing", F.col("customer_id").isNull()),
    ("month not valid", F.try_to_timestamp("month", F.lit("yyyy-MM")).isNull()),
    ("data usage is negative", F.col("data_gb") < 0),
])
save(good.dropDuplicates(["customer_id", "month"]), "tel_usage_silver")
save(bad, "tel_usage_rejected")
save(table("tel_complaints_bronze").withColumn("complaint_date", clean_date("complaint_date")).dropDuplicates(["complaint_id"]), "tel_complaints_silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: one row per customer
# MAGIC I compare the usage of Oct-Dec with Jul-Sep. A big drop is a warning sign.

# COMMAND ----------

usage_change = (table("tel_usage_silver").groupBy("customer_id")
    .agg(F.avg(F.when(F.col("month").between("2025-07", "2025-09"), F.col("data_gb"))).alias("old_usage"),
         F.avg(F.when(F.col("month").between("2025-10", "2025-12"), F.col("data_gb"))).alias("new_usage"))
    .withColumn("usage_change_pct", F.round((F.col("new_usage") / F.nullif(F.col("old_usage"), F.lit(0.0)) - 1) * 100, 1)))
complaints = table("tel_complaints_silver").groupBy("customer_id").agg(F.count("*").alias("complaints"))

customer = (table("tel_customers_silver")
    .join(usage_change.select("customer_id", "usage_change_pct"), "customer_id", "left")
    .join(complaints, "customer_id", "left").fillna({"complaints": 0})
    .withColumn("risk_score",
        F.when(F.col("contract") == "Monthly", 1).otherwise(0)
        + F.when(F.col("complaints") >= 2, 2).otherwise(0)
        + F.when(F.col("usage_change_pct") <= -30, 3).otherwise(0))
    .withColumn("risk_level", F.when(F.col("has_left") == 1, "Already left")
        .when(F.col("risk_score") >= 4, "High").when(F.col("risk_score") >= 2, "Medium").otherwise("Low")))
save(customer, "tel_customer_gold")

# COMMAND ----------

churn_pct = F.round(100 * F.avg("has_left"), 1).alias("churn_pct")
save(table("tel_customer_gold").groupBy("contract").agg(F.count("*").alias("customers"), churn_pct), "tel_contract_gold")
groups = F.when(F.col("complaints") >= 3, "3 or more").otherwise(F.col("complaints").cast("string"))
save(table("tel_customer_gold").withColumn("complaint_group", groups).groupBy("complaint_group").agg(F.count("*").alias("customers"), churn_pct), "tel_complaint_gold")
display(table("tel_contract_gold"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1. Active customers at high risk: the team should call them
# MAGIC SELECT customer_id, plan, contract, complaints, usage_change_pct, risk_score
# MAGIC FROM portfolio.tel_customer_gold
# MAGIC WHERE risk_level = 'High'
# MAGIC ORDER BY risk_score DESC, usage_change_pct, customer_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2. Customers who left in each month, with a running total
# MAGIC SELECT DATE_FORMAT(left_date, 'yyyy-MM') AS month, COUNT(*) AS customers_left,
# MAGIC        SUM(COUNT(*)) OVER (ORDER BY DATE_FORMAT(left_date, 'yyyy-MM')) AS running_total
# MAGIC FROM portfolio.tel_customers_silver
# MAGIC WHERE left_date IS NOT NULL
# MAGIC GROUP BY DATE_FORMAT(left_date, 'yyyy-MM')
# MAGIC ORDER BY month;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3. Customers who never complained but still left
# MAGIC SELECT COUNT(*) AS customers
# MAGIC FROM portfolio.tel_customers_silver c
# MAGIC LEFT JOIN portfolio.tel_complaints_silver p ON c.customer_id = p.customer_id
# MAGIC WHERE p.customer_id IS NULL AND c.has_left = 1;
