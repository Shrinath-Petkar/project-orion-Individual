# Databricks notebook source
# MAGIC %sql
# MAGIC DESCRIBE TABLE brickbuilder.gold.fact_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE brickbuilder.gold.fact_doctor_visit;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE brickbuilder.gold.fact_prescription;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE brickbuilder.gold.fact_training

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE brickbuilder.gold.fact_sample_distribution

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE brickbuilder.gold.fact_route

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE brickbuilder.gold.fact_geo_validation

# COMMAND ----------



# COMMAND ----------

tables = [
    "fact_sales",
    "fact_doctor_visit",
    "fact_prescription",
    "fact_training",
    "fact_sample_distribution",
    "fact_route",
    "fact_geo_validation"
]

for table in tables:
    df = spark.sql(f"DESCRIBE TABLE brickbuilder.gold.{table}")
    print(f"Description for table: {table}")
    display(df)

# COMMAND ----------

gold_tables = [row.name for row in spark.catalog.listTables("brickbuilder.gold")]
 
for table in gold_tables:
    df = spark.table(f"brickbuilder.gold.{table}")
    print(f"Table: gold.{table}")
    print("Columns:", df.columns)
    print("==============================")

# COMMAND ----------

