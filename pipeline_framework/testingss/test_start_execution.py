# Databricks notebook source
import sys
sys.path.insert(
    0,
    "/Workspace/DG_Audit_works"
)

# COMMAND ----------

from pipeline_framework.context.pipeline_context import PipelineContext
from pipeline_framework.managers.audit_manager import AuditManager

# COMMAND ----------



# Create Context
context = PipelineContext()

context.pipeline_name = "Bronze Excel Ingestion"
context.layer = "Bronze"

context.source_system = "Learnsphere LMS"
context.source_path = "/Volumes/orion_hackathon/raw_landing/data/Learnsphere_Lms"
context.source_file = "Learnsphere LMS.xlsx"
context.source_sheet = "Attendance"

context.target_catalog = "orion"
context.target_schema = "bronze"
context.target_table = "attendance"

context.records_read = 0
context.records_written = 0
context.records_rejected = 0

# Create Audit Manager
audit = AuditManager(
    spark=spark,
    audit_table="test_catalog.audit.pipeline_execution_audit",
    log_table="test_catalog.audit.pipeline_execution_logs"
)

# Start Execution
audit.start_execution(context)


# COMMAND ----------

# Simulate pipeline work
import time
time.sleep(3)

# Populate metrics
context.records_read = 100
context.records_written = 98
context.records_rejected = 2

audit.complete_execution(context)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM test_catalog.audit.pipeline_execution_audit
# MAGIC ORDER BY start_time DESC
# MAGIC LIMIT 1;