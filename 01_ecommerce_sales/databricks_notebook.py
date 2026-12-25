# Databricks notebook source
# MAGIC %md
# MAGIC # Project 1: E-commerce sales and customer analysis
# MAGIC **Practice project, sample data.** Raw orders go to bronze, clean orders to silver, and sales reports to gold.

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
# MAGIC ### Bronze: load the files as they are

# COMMAND ----------

for name in ["ecom_customers", "ecom_products", "ecom_orders", "ecom_order_items"]:
    save(read_raw(name).withColumn("load_time", F.current_timestamp()), f"{name}_bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver: reject bad rows first, then remove duplicates

# COMMAND ----------

orders = (table("ecom_orders_bronze")
    .withColumn("order_date", clean_date("order_date"))
    .withColumn("status", F.initcap(F.trim("status"))))

orders_good, orders_bad = split_good_bad(orders, [
    ("customer id missing", F.col("customer_id").isNull()),
    ("order date not valid", F.col("order_date").isNull()),
])
save(orders_good.dropDuplicates(["order_id"]), "ecom_orders_silver")
save(orders_bad, "ecom_orders_rejected")

items = (table("ecom_order_items_bronze")
    .withColumn("quantity", number("quantity"))
    .withColumn("unit_price", number("unit_price", "double"))
    .withColumn("discount_pct", number("discount_pct", "double")))
items_good, items_bad = split_good_bad(items, [
    ("quantity not valid", F.col("quantity").isNull() | (F.col("quantity") <= 0)),
])
save(items_good.dropDuplicates(["order_id", "product_id"])
     .withColumn("net_amount", F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct") / 100), 2)),
     "ecom_order_items_silver")
save(items_bad, "ecom_order_items_rejected")

save(table("ecom_customers_bronze").withColumn("city", F.initcap(F.trim("city"))).dropDuplicates(["customer_id"]), "ecom_customers_silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: one sales table that all reports use
# MAGIC Only delivered orders count as revenue. The products table is small, so I use a broadcast join.

# COMMAND ----------

sales = (table("ecom_orders_silver").filter("status = 'Delivered'")
    .join(table("ecom_order_items_silver").drop("load_time"), "order_id")
    .join(F.broadcast(table("ecom_products_bronze").select("product_id", "product_name", "category")), "product_id")
    .join(table("ecom_customers_silver").select("customer_id", "city"), "customer_id")
    .select("order_id", "order_date", "customer_id", "city", "product_name", "category", "payment_mode", "quantity", "net_amount"))
save(sales, "ecom_sales_gold")

# COMMAND ----------

monthly = (table("ecom_sales_gold")
    .groupBy(F.date_format("order_date", "yyyy-MM").alias("month"))
    .agg(F.countDistinct("order_id").alias("orders"), F.round(F.sum("net_amount"), 2).alias("revenue")))
by_month = Window.orderBy("month")
monthly = (monthly.withColumn("previous_revenue", F.lag("revenue").over(by_month))
    .withColumn("growth_pct", F.round((F.col("revenue") / F.col("previous_revenue") - 1) * 100, 1)))
save(monthly, "ecom_monthly_gold")
display(table("ecom_monthly_gold").orderBy("month"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Gold: customer segments
# MAGIC Recency = days since the last order. Frequency = number of orders. Monetary = money spent.

# COMMAND ----------

last_day = F.to_date(F.lit("2025-12-31"))
segments = (table("ecom_sales_gold").groupBy("customer_id", "city")
    .agg(F.datediff(last_day, F.max("order_date")).alias("recency_days"),
         F.countDistinct("order_id").alias("frequency"),
         F.round(F.sum("net_amount"), 2).alias("monetary"))
    .withColumn("segment",
        F.when((F.col("frequency") >= 5) & (F.col("recency_days") <= 60), "Loyal")
         .when(F.col("recency_days") > 120, "Going away")
         .when(F.col("frequency") == 1, "One time")
         .otherwise("Regular")))
save(segments, "ecom_segments_gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1. Top 2 products in each category by revenue
# MAGIC WITH product_sales AS (
# MAGIC   SELECT category, product_name, ROUND(SUM(net_amount), 2) AS revenue
# MAGIC   FROM portfolio.ecom_sales_gold
# MAGIC   GROUP BY category, product_name
# MAGIC ), ranked AS (
# MAGIC   SELECT *, ROW_NUMBER() OVER (PARTITION BY category ORDER BY revenue DESC) AS rn
# MAGIC   FROM product_sales
# MAGIC )
# MAGIC SELECT category, product_name, revenue FROM ranked WHERE rn <= 2 ORDER BY category, rn;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2. How many customers are in each segment, and how much revenue do they bring?
# MAGIC SELECT segment, COUNT(*) AS customers, ROUND(SUM(monetary), 2) AS revenue
# MAGIC FROM portfolio.ecom_segments_gold
# MAGIC GROUP BY segment
# MAGIC ORDER BY revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3. Cancelled order percentage for each payment mode
# MAGIC SELECT payment_mode, COUNT(*) AS orders,
# MAGIC        ROUND(100.0 * SUM(CASE WHEN status = 'Cancelled' THEN 1 ELSE 0 END) / COUNT(*), 1) AS cancelled_pct
# MAGIC FROM portfolio.ecom_orders_silver
# MAGIC GROUP BY payment_mode
# MAGIC ORDER BY cancelled_pct DESC;
