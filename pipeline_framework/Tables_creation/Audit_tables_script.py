# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS test_catalog.audit.pipeline_execution_audit
# MAGIC (
# MAGIC     execution_id STRING,
# MAGIC     job_id STRING,
# MAGIC     task_key STRING,
# MAGIC
# MAGIC     pipeline_name STRING,
# MAGIC     layer STRING,
# MAGIC
# MAGIC     source_system STRING,
# MAGIC     source_path STRING,
# MAGIC     source_file STRING,
# MAGIC     source_sheet STRING,
# MAGIC
# MAGIC     target_catalog STRING,
# MAGIC     target_schema STRING,
# MAGIC     target_table STRING,
# MAGIC
# MAGIC     status STRING,
# MAGIC
# MAGIC     start_time TIMESTAMP,
# MAGIC     end_time TIMESTAMP,
# MAGIC
# MAGIC     duration_seconds DOUBLE,
# MAGIC
# MAGIC     records_read BIGINT,
# MAGIC     records_written BIGINT,
# MAGIC     records_rejected BIGINT,
# MAGIC
# MAGIC     error_message STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS test_catalog.audit.pipeline_execution_logs
# MAGIC (
# MAGIC     execution_id STRING,
# MAGIC
# MAGIC     log_time TIMESTAMP,
# MAGIC
# MAGIC     log_level STRING,
# MAGIC
# MAGIC     component STRING,
# MAGIC
# MAGIC     event STRING,
# MAGIC
# MAGIC     message STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table test_catalog.audit.pipeline_execution_audit;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE test_catalog.audit.pipeline_execution_audit
# MAGIC ADD COLUMN error_type STRING;

# COMMAND ----------

# MAGIC %sql
# MAGIC truncate table test_catalog.audit.pipeline_execution_audit;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from test_catalog.audit.pipeline_execution_audit;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from test_catalog.audit.pipeline_execution_logs;