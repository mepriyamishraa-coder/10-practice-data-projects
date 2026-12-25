# Databricks notebook source
# MAGIC %md
# MAGIC # Project 9: HR headcount and attrition
# MAGIC **Practice project, sample data.** Attrition means employees leaving the company. It shows headcount, exits and team size.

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

save(read_raw("hr_employees").withColumn("load_time", F.current_timestamp()), "hr_employees_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver

# COMMAND ----------

emp = (table("hr_employees_bronze").withColumn("join_date", clean_date("join_date"))
    .withColumn("exit_date", clean_date("exit_date")).withColumn("department", F.trim("department")))
# HR and IT are short forms, so initcap would change them to Hr and It
emp = emp.withColumn("department", F.when(F.upper("department").isin("HR", "IT"), F.upper("department")).otherwise(F.initcap("department")))
good, bad = split_good_bad(emp, [
    ("exit date is before join date", F.col("exit_date") < F.col("join_date")),
    ("join date not valid", F.col("join_date").isNull()),
])
save(good.drop("load_time").dropDuplicates(["employee_id"]), "hr_employees_silver")
save(bad, "hr_employees_rejected")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: headcount for each month
# MAGIC First I make a small calendar table with 12 months. Then a range join counts who was working on the last day of each month.

# COMMAND ----------

calendar = (spark.sql("SELECT explode(sequence(DATE'2025-01-01', DATE'2025-12-01', INTERVAL 1 MONTH)) AS month_start")
    .withColumn("month_end", F.last_day("month_start")))
e = table("hr_employees_silver")
headcount = (calendar.join(e, (e.join_date <= calendar.month_end) & (e.exit_date.isNull() | (e.exit_date > calendar.month_end)), "left")
    .groupBy("month_start").agg(F.count("employee_id").alias("closing_headcount")))
joined = e.groupBy(F.trunc("join_date", "month").alias("month_start")).agg(F.count("*").alias("joined"))
left_ = e.filter("exit_date is not null").groupBy(F.trunc("exit_date", "month").alias("month_start")).agg(F.count("*").alias("exits"))
monthly = (headcount.join(joined, "month_start", "left").join(left_, "month_start", "left").fillna(0, ["joined", "exits"])
    .withColumn("opening_headcount", F.col("closing_headcount") - F.col("joined") + F.col("exits")))
save(monthly.select("month_start", "opening_headcount", "joined", "exits", "closing_headcount"), "hr_monthly_gold")
display(table("hr_monthly_gold").orderBy("month_start"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: attrition by department
# MAGIC Attrition % = exits in the year / average headcount x 100. Average headcount = (start + end) / 2.

# COMMAND ----------

year_start, year_end = F.to_date(F.lit("2025-01-01")), F.to_date(F.lit("2025-12-31"))
dept = (e.groupBy("department").agg(
        F.sum(F.when(F.col("join_date") < year_start, 1).otherwise(0)).alias("start_headcount"),
        F.sum(F.when(F.col("exit_date").isNull() | (F.col("exit_date") > year_end), 1).otherwise(0)).alias("end_headcount"),
        F.count("exit_date").alias("exits"))
    .withColumn("attrition_pct", F.round(100 * F.col("exits") / ((F.col("start_headcount") + F.col("end_headcount")) / 2), 1)))
save(dept, "hr_department_gold")
save(e.filter("exit_date is not null").groupBy("exit_reason").agg(F.count("*").alias("exits")), "hr_exit_reason_gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1. Self join: active team size of each manager
# MAGIC SELECT m.employee_id AS manager_id, m.department, COUNT(*) AS team_size
# MAGIC FROM portfolio.hr_employees_silver e
# MAGIC JOIN portfolio.hr_employees_silver m ON e.manager_id = m.employee_id
# MAGIC WHERE e.exit_date IS NULL
# MAGIC GROUP BY m.employee_id, m.department
# MAGIC ORDER BY team_size DESC, manager_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2. Employees who left within 1 year of joining, by department
# MAGIC SELECT department, COUNT(*) AS early_exits
# MAGIC FROM portfolio.hr_employees_silver
# MAGIC WHERE exit_date < ADD_MONTHS(join_date, 12)
# MAGIC GROUP BY department
# MAGIC ORDER BY early_exits DESC, department;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3. Main exit reason in each department
# MAGIC WITH r AS (
# MAGIC   SELECT department, exit_reason, COUNT(*) AS exits,
# MAGIC          DENSE_RANK() OVER (PARTITION BY department ORDER BY COUNT(*) DESC) AS rnk
# MAGIC   FROM portfolio.hr_employees_silver
# MAGIC   WHERE exit_date IS NOT NULL
# MAGIC   GROUP BY department, exit_reason
# MAGIC )
# MAGIC SELECT department, exit_reason, exits FROM r WHERE rnk = 1 ORDER BY department, exit_reason;
