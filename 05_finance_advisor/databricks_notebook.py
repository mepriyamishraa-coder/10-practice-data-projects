# Databricks notebook source
# MAGIC %md
# MAGIC # Project 5: Finance advisor portfolio and SIP tracker
# MAGIC **Practice project, sample data.** It shows which clients need a portfolio review and who missed a SIP payment.
# MAGIC SIP = a fixed amount invested every month. The target percentages here are examples, not advice.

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

for name in ["fin_clients", "fin_holdings", "fin_sip_schedule", "fin_sip_payments"]:
    save(read_raw(name).withColumn("load_time", F.current_timestamp()), f"{name}_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver

# COMMAND ----------

save(table("fin_clients_bronze").withColumn("risk_profile", F.initcap(F.trim("risk_profile")))
     .drop("load_time").dropDuplicates(["client_id"]), "fin_clients_silver")

holdings = (table("fin_holdings_bronze").withColumn("invested_amount", number("invested_amount", "double"))
    .withColumn("current_value", number("current_value", "double")))
h_good, h_bad = split_good_bad(holdings, [
    ("invested amount missing", F.col("invested_amount").isNull()),
    ("invested amount is negative", F.col("invested_amount") < 0),
])
save(h_good.dropDuplicates(["holding_id"]), "fin_holdings_silver")
save(h_bad, "fin_holdings_rejected")

save(table("fin_sip_schedule_bronze").withColumn("due_date", clean_date("due_date"))
     .withColumn("sip_amount", number("sip_amount", "double")).drop("load_time"), "fin_sip_schedule_silver")
payments = (table("fin_sip_payments_bronze").withColumn("paid_date", clean_date("paid_date"))
    .withColumn("paid_amount", number("paid_amount", "double")))
p_good, p_bad = split_good_bad(payments, [("installment id missing", F.col("installment_id").isNull())])
save(p_good.dropDuplicates(["payment_id"]), "fin_sip_payments_silver")
save(p_bad, "fin_sip_payments_rejected")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: client portfolio (pivot turns asset classes into columns)

# COMMAND ----------

pivoted = (table("fin_holdings_silver").groupBy("client_id")
    .pivot("asset_class", ["Equity", "Debt", "Gold"]).agg(F.sum("current_value")).fillna(0)
    .withColumnsRenamed({"Equity": "equity_value", "Debt": "debt_value", "Gold": "gold_value"}))
invested = table("fin_holdings_silver").groupBy("client_id").agg(F.sum("invested_amount").alias("invested_amount"))

portfolio = (table("fin_clients_silver").join(pivoted, "client_id").join(invested, "client_id")
    .withColumn("current_value", F.col("equity_value") + F.col("debt_value") + F.col("gold_value"))
    .withColumn("return_pct", F.round((F.col("current_value") / F.col("invested_amount") - 1) * 100, 1))
    .withColumn("equity_pct", F.round(100 * F.col("equity_value") / F.col("current_value"), 1))
    .withColumn("target_equity_pct", F.when(F.col("risk_profile") == "Low", 30).when(F.col("risk_profile") == "Medium", 50).otherwise(70))
    .withColumn("difference", F.round(F.col("equity_pct") - F.col("target_equity_pct"), 1))
    .withColumn("review_status", F.when(F.col("difference") > 10, "Too much equity")
        .when(F.col("difference") < -10, "Too little equity").otherwise("On target")))
save(portfolio, "fin_portfolio_gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: missed SIP list
# MAGIC A left anti join keeps only the due installments that have no payment.

# COMMAND ----------

missed = table("fin_sip_schedule_silver").join(table("fin_sip_payments_silver"), "installment_id", "left_anti")
save(missed.join(table("fin_clients_silver").select("client_id", "advisor_id"), "client_id"), "fin_missed_sip_gold")

paid = table("fin_sip_payments_silver").groupBy("installment_id").agg(F.sum("paid_amount").alias("paid_amount"))
monthly = (table("fin_sip_schedule_silver").join(paid, "installment_id", "left")
    .groupBy(F.date_format("due_date", "yyyy-MM").alias("month"))
    .agg(F.sum("sip_amount").alias("due_amount"), F.sum(F.coalesce("paid_amount", F.lit(0.0))).alias("collected_amount"))
    .withColumn("collection_pct", F.round(100 * F.col("collected_amount") / F.col("due_amount"), 1)))
save(monthly, "fin_sip_monthly_gold")
display(table("fin_sip_monthly_gold").orderBy("month"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1. How many clients need a review in each risk profile?
# MAGIC SELECT risk_profile, review_status, COUNT(*) AS clients
# MAGIC FROM portfolio.fin_portfolio_gold
# MAGIC GROUP BY risk_profile, review_status
# MAGIC ORDER BY risk_profile, clients DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2. Clients who missed 3 or more SIP installments: call them first
# MAGIC SELECT client_id, advisor_id, COUNT(*) AS missed_installments, SUM(sip_amount) AS missed_amount
# MAGIC FROM portfolio.fin_missed_sip_gold
# MAGIC GROUP BY client_id, advisor_id
# MAGIC HAVING COUNT(*) >= 3
# MAGIC ORDER BY missed_installments DESC, missed_amount DESC, client_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3. Portfolio value handled by each advisor, with share of total
# MAGIC SELECT advisor_id, COUNT(*) AS clients, ROUND(SUM(current_value), 0) AS portfolio_value,
# MAGIC        ROUND(100 * SUM(current_value) / SUM(SUM(current_value)) OVER (), 1) AS share_pct
# MAGIC FROM portfolio.fin_portfolio_gold
# MAGIC GROUP BY advisor_id
# MAGIC ORDER BY portfolio_value DESC;
