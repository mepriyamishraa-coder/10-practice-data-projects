# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: run this once
# MAGIC It makes one schema for the tables and one volume (a folder) for the CSV files.
# MAGIC If your catalog is not `workspace`, change the name here and in `RAW_PATH` in each notebook.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.portfolio;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.portfolio.raw;

# COMMAND ----------

# MAGIC %md
# MAGIC Now upload the CSV files: **New > Add or upload data > Upload files to a volume**, and choose the volume `workspace.portfolio.raw`.
# MAGIC After the upload, run the next cell. You should see the file names.

# COMMAND ----------

display(spark.sql("LIST '/Volumes/workspace/portfolio/raw'"))
