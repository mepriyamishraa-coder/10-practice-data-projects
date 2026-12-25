# Databricks notebook source
# MAGIC %md
# MAGIC # Project 4: Share market price analysis
# MAGIC **Practice project. Company names and prices are invented.** This is for learning, not investment advice.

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

for name in ["stock_companies", "stock_daily_prices"]:
    save(read_raw(name).withColumn("load_time", F.current_timestamp()), f"{name}_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver

# COMMAND ----------

prices = (table("stock_daily_prices_bronze")
    .withColumn("trade_date", clean_date("trade_date"))
    .withColumn("symbol", F.upper(F.trim("symbol"))))
for c in ["open", "high", "low", "close"]:
    prices = prices.withColumn(c, number(c, "double"))
prices = prices.withColumn("volume", number("volume", "bigint"))
good, bad = split_good_bad(prices, [
    ("symbol missing", F.col("symbol").isNull()),
    ("high price is lower than low price", F.col("high") < F.col("low")),
    ("date or close price not valid", F.col("trade_date").isNull() | F.col("close").isNull()),
])
save(good.dropDuplicates(["symbol", "trade_date"]), "stock_prices_silver")
save(bad, "stock_prices_rejected")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: daily signals with window functions
# MAGIC The moving average stays empty until enough days are available.

# COMMAND ----------

by_stock = Window.partitionBy("symbol").orderBy("trade_date")
last_20 = by_stock.rowsBetween(-19, 0)
last_50 = by_stock.rowsBetween(-49, 0)
daily = (table("stock_prices_silver")
    .join(F.broadcast(table("stock_companies_bronze").select("symbol", "sector")), "symbol")
    .withColumn("day_number", F.row_number().over(by_stock))
    .withColumn("previous_close", F.lag("close").over(by_stock))
    .withColumn("daily_return_pct", F.round((F.col("close") / F.col("previous_close") - 1) * 100, 3))
    .withColumn("avg_20_day", F.when(F.col("day_number") >= 20, F.round(F.avg("close").over(last_20), 2)))
    .withColumn("avg_50_day", F.when(F.col("day_number") >= 50, F.round(F.avg("close").over(last_50), 2)))
    .withColumn("trend", F.when(F.col("avg_50_day").isNull(), "Not enough days")
        .when(F.col("avg_20_day") > F.col("avg_50_day"), "Up").otherwise("Down")))
save(daily.select("trade_date", "symbol", "sector", "close", "volume", "daily_return_pct", "avg_20_day", "avg_50_day", "trend"), "stock_daily_gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: one row per stock

# COMMAND ----------

summary = (table("stock_daily_gold").groupBy("symbol", "sector")
    .agg(F.min_by("close", "trade_date").alias("first_close"),
         F.max_by("close", "trade_date").alias("last_close"),
         F.max("close").alias("highest_close"), F.min("close").alias("lowest_close"),
         F.round(F.stddev("daily_return_pct"), 2).alias("volatility_pct"),
         F.max_by("trend", "trade_date").alias("latest_trend"))
    .withColumn("year_return_pct", F.round((F.col("last_close") / F.col("first_close") - 1) * 100, 1)))
save(summary, "stock_summary_gold")
display(table("stock_summary_gold").orderBy(F.desc("year_return_pct")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1. Best and worst stock in the year
# MAGIC SELECT symbol, sector, year_return_pct,
# MAGIC        RANK() OVER (ORDER BY year_return_pct DESC) AS return_rank
# MAGIC FROM portfolio.stock_summary_gold
# MAGIC ORDER BY return_rank;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2. Days when a stock moved up (20-day average crossed above 50-day average)
# MAGIC WITH t AS (
# MAGIC   SELECT symbol, trade_date, close, trend,
# MAGIC          LAG(trend) OVER (PARTITION BY symbol ORDER BY trade_date) AS previous_trend
# MAGIC   FROM portfolio.stock_daily_gold
# MAGIC )
# MAGIC SELECT symbol, trade_date, close
# MAGIC FROM t
# MAGIC WHERE trend = 'Up' AND previous_trend = 'Down'
# MAGIC ORDER BY symbol, trade_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3. Average return and risk for each sector
# MAGIC SELECT sector, ROUND(AVG(year_return_pct), 1) AS average_return_pct, ROUND(AVG(volatility_pct), 2) AS average_volatility
# MAGIC FROM portfolio.stock_summary_gold
# MAGIC GROUP BY sector
# MAGIC ORDER BY average_return_pct DESC;
