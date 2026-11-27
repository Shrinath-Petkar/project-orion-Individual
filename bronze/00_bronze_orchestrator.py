# Databricks notebook source
dbutils.widgets.text("catalog_name", "brickbuilder")
dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("config_schema", "config")
dbutils.widgets.text("audit_schema", "audit")
dbutils.widgets.text("raw_volume_folder", "raw")

# COMMAND ----------

# MAGIC %run ./01_setup_bronze_env

# COMMAND ----------

# MAGIC %run ./02_ingest_excel_to_bronze