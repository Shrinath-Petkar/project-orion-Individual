# Databricks notebook source
# Step 1 — Create schemas in brickbuilder catalog

CATALOG = "brickbuilder"

# Set catalog first
spark.sql(f"USE CATALOG {CATALOG}")
print(f"✅ Using catalog : {CATALOG}")

# Create schemas
schemas = ["bronze", "config", "audit"]

for schema in schemas:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    print(f"✅ Schema created : {CATALOG}.{schema}")

# Verify
display(spark.sql("SHOW SCHEMAS"))

# COMMAND ----------

# Check available catalogs
display(spark.sql("SHOW CATALOGS"))

# COMMAND ----------

# Verify brickbuilder catalog accessible
spark.sql("SHOW CATALOGS")
display(spark.sql("SHOW SCHEMAS IN default"))

# COMMAND ----------

# Quick — Convert Quiz Assessment sheet to Delta

spark.sql("USE CATALOG brickbuilder")

from pyspark.sql.functions import monotonically_increasing_id, md5, concat_ws, col, current_timestamp, lit, current_date
import re

# Step 1 — Read Excel
df_raw = (
    spark.read
    .format("excel")
    .option("header",      "false")
    .option("dataAddress", "Ayan_Quiz Assessment Data")
    .option("inferSchema", "false")
    .load("/Volumes/brickbuilder/bronze/raw/learnsphere_lms/Learnsphere LMS.xlsx")
)

# Step 2 — Extract headers
header_data = df_raw.collect()[0]
new_headers = [
    str(val) if val is not None else f"col_{i}"
    for i, val in enumerate(header_data)
]

# Step 3 — Filter header row
df_indexed = df_raw.withColumn("_row_idx", monotonically_increasing_id())
df_data    = df_indexed.filter(df_indexed._row_idx > 0).drop("_row_idx")

# Step 4 — Rename columns
for old, new in zip(df_data.columns, new_headers):
    df_data = df_data.withColumnRenamed(old, new)

# Step 5 — Drop unnamed columns
cols_to_keep = [c for c in df_data.columns if not c.startswith("col_")]
df_data = df_data.select(cols_to_keep)

# Step 6 — Sanitize columns
clean_cols = []
for c in df_data.columns:
    new_c = c.lower()
    new_c = new_c.replace("#", "_").replace("/", "_")
    new_c = re.sub(r'[^a-z0-9_]', '_', new_c)
    new_c = re.sub(r'_+', '_', new_c)
    new_c = new_c.strip('_')
    clean_cols.append(new_c)

for old, new in zip(df_data.columns, clean_cols):
    df_data = df_data.withColumnRenamed(old, new)

# Step 7 — Add hash + metadata
business_cols = df_data.columns
df_data = df_data.withColumn(
    "_row_hash",
    md5(concat_ws("||", *[col(c).cast("string") for c in business_cols]))
)
df_data = (
    df_data
    .withColumn("modified_date", current_date())
    .withColumn("_ingested_at",  current_timestamp())
    .withColumn("_source_file",  lit("/Volumes/brickbuilder/bronze/raw/learnsphere_lms/Learnsphere LMS.xlsx"))
    .withColumn("_sheet_name",   lit("Ayan_Quiz Assessment Data"))
    .withColumn("_run_id",       lit("test_run"))
)

# Step 8 — Write to Delta
(
    df_data.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("brickbuilder.bronze.lms_quiz_assessment")
)

print(f"✅ Done!")
print(f"   Rows    : {df_data.count()}")
print(f"   Columns : {df_data.columns}")
display(spark.read.table("brickbuilder.bronze.lms_quiz_assessment").limit(3))

# COMMAND ----------

display(spark.read.table("brickbuilder.bronze.medisphere_mtp").limit(3))

# COMMAND ----------

display(spark.read.table("brickbuilder.bronze.medisphere_prescription_rx").limit(3))

# COMMAND ----------

display(spark.read.table("brickbuilder.bronze.master_primary_sales").limit(3))

# COMMAND ----------

display(spark.read.table("brickbuilder.bronze.lms_login_activity"))

# COMMAND ----------

display(
    spark.read
    .table("brickbuilder.audit.ingestion_watermark")
    .filter("sheet_name = 'Ayan_Quiz Assessment Data'")
)

# COMMAND ----------

