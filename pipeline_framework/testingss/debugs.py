# Databricks notebook source
import sys
sys.path.insert(
    0,
    "/Workspace/DG_Audit_works"
)

# COMMAND ----------

from pipeline_framework.context.pipeline_context import PipelineContext
from pipeline_framework.managers.audit_manager import AuditManager

context = PipelineContext()

audit = AuditManager(
    spark=spark,
    audit_table="audit.pipeline_execution_audit",
    log_table="audit.pipeline_execution_logs"
)

# COMMAND ----------

audit._initialize_execution_context(context)

# COMMAND ----------

print("Execution ID :", context.execution_id)
print("Job ID       :", context.job_id)
print("Task Key     :", context.task_key)
print("Start Time   :", context.start_time)
print("Status       :", context.status)