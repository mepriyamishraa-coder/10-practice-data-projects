# Databricks notebook source
# MAGIC %md
# MAGIC # Project 3: University student performance
# MAGIC **Practice project, sample data.** It finds students who need help early, using attendance and marks.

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

for name in ["uni_students", "uni_attendance", "uni_marks"]:
    save(read_raw(name).withColumn("load_time", F.current_timestamp()), f"{name}_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver

# COMMAND ----------

students = table("uni_students_bronze").withColumn("department", F.initcap(F.trim("department"))).drop("load_time")
save(students.dropDuplicates(["student_id"]), "uni_students_silver")

marks = (table("uni_marks_bronze").withColumn("subject", F.initcap(F.trim("subject")))
    .withColumn("marks_text", F.col("marks")).withColumn("marks", number("marks")))
marks_good, marks_bad = split_good_bad(marks, [
    ("marks are not a number", F.col("marks").isNull()),
    ("marks are not between 0 and 100", ~F.col("marks").between(0, 100)),
])
save(marks_good.dropDuplicates(["mark_id"]), "uni_marks_silver")
save(marks_bad, "uni_marks_rejected")

att = table("uni_attendance_bronze").withColumn("classes_held", number("classes_held")).withColumn("classes_attended", number("classes_attended"))
att_good, att_bad = split_good_bad(att, [("attended more classes than held", F.col("classes_attended") > F.col("classes_held"))])
save(att_good.dropDuplicates(["student_id", "month"]), "uni_attendance_silver")
save(att_bad, "uni_attendance_rejected")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: one row per student
# MAGIC I group marks and attendance separately before the join. If I join first, rows multiply and the totals become wrong.

# COMMAND ----------

result = (table("uni_marks_silver").groupBy("student_id")
    .agg(F.round(F.avg("marks"), 1).alias("average_marks"),
         F.sum(F.when(F.col("marks") < 40, 1).otherwise(0)).alias("failed_subjects")))
attendance = (table("uni_attendance_silver").groupBy("student_id")
    .agg(F.round(100 * F.sum("classes_attended") / F.sum("classes_held"), 1).alias("attendance_pct")))

student_gold = (table("uni_students_silver").join(result, "student_id", "left").join(attendance, "student_id", "left")
    .withColumn("result", F.when(F.col("failed_subjects") == 0, "Pass").otherwise("Fail"))
    .withColumn("risk_level",
        F.when((F.col("attendance_pct") < 75) & (F.col("failed_subjects") > 0), "High")
         .when((F.col("attendance_pct") < 75) | (F.col("failed_subjects") > 0), "Medium")
         .otherwise("Low"))
    .withColumn("department_rank", F.dense_rank().over(Window.partitionBy("department").orderBy(F.desc("average_marks")))))
save(student_gold, "uni_student_gold")

# COMMAND ----------

department = (table("uni_student_gold").groupBy("department")
    .agg(F.count("*").alias("students"),
         F.round(F.avg("average_marks"), 1).alias("average_marks"),
         F.round(100 * F.avg(F.when(F.col("result") == "Pass", 1).otherwise(0)), 1).alias("pass_pct"),
         F.sum(F.when(F.col("risk_level") == "High", 1).otherwise(0)).alias("high_risk_students")))
save(department, "uni_department_gold")

subject = (table("uni_marks_silver").groupBy("subject")
    .agg(F.round(F.avg("marks"), 1).alias("average_marks"),
         F.round(100 * F.avg(F.when(F.col("marks") < 40, 1).otherwise(0)), 1).alias("fail_pct")))
save(subject, "uni_subject_gold")
display(table("uni_department_gold"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1. Top 3 ranks in every department (students with the same marks share a rank)
# MAGIC SELECT department, department_rank, student_id, average_marks
# MAGIC FROM portfolio.uni_student_gold
# MAGIC WHERE department_rank <= 3
# MAGIC ORDER BY department, department_rank, student_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2. Do students with low attendance get lower marks?
# MAGIC SELECT CASE WHEN attendance_pct < 65 THEN '1. Below 65'
# MAGIC             WHEN attendance_pct < 75 THEN '2. 65 to 74.9'
# MAGIC             WHEN attendance_pct < 85 THEN '3. 75 to 84.9'
# MAGIC             ELSE '4. 85 and above' END AS attendance_group,
# MAGIC        COUNT(*) AS students, ROUND(AVG(average_marks), 1) AS average_marks
# MAGIC FROM portfolio.uni_student_gold
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3. Students who failed 2 or more subjects
# MAGIC SELECT s.student_id, s.department, COUNT(*) AS failed_subjects
# MAGIC FROM portfolio.uni_students_silver s
# MAGIC JOIN portfolio.uni_marks_silver m ON s.student_id = m.student_id
# MAGIC WHERE m.marks < 40
# MAGIC GROUP BY s.student_id, s.department
# MAGIC HAVING COUNT(*) >= 2
# MAGIC ORDER BY failed_subjects DESC, s.student_id;
