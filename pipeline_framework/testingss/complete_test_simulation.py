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

# ---------------------------------------------
# Create Context
# ---------------------------------------------

context = PipelineContext()

context.pipeline_name = "Audit Integration Test"
context.layer = "Bronze"

context.source_system = "Learnsphere LMS"
context.source_file = "Learnsphere LMS.xlsx"
context.source_sheet = "Attendance"

context.target_catalog = "test_catalog"
context.target_schema = "bronze"
context.target_table = "attendance"

# COMMAND ----------

# ---------------------------------------------
# Audit Manager
# ---------------------------------------------

audit = AuditManager(
    spark=spark,
    audit_table="test_catalog.audit.pipeline_execution_audit",
    log_table="test_catalog.audit.pipeline_execution_logs"
)

# COMMAND ----------

try:

    # -----------------------------------------
    # Start Execution
    # -----------------------------------------

    audit.start_execution(context)

    # -----------------------------------------
    # Logs
    # -----------------------------------------

    audit.log_info(
        context,
        event="Pipeline Started",
        message="Bronze ingestion has started."
    )

    audit.log_info(
        context,
        component="ExcelReader",
        event="Read Excel",
        message="Reading Attendance sheet."
    )

    audit.log_warning(
        context,
        component="Validator",
        event="Duplicate Rows",
        message="5 duplicate rows detected."
    )

    # -----------------------------------------
    # Simulate Metrics
    # -----------------------------------------

    context.records_read = 1000
    context.records_written = 995
    context.records_rejected = 5

    # -----------------------------------------
    # Complete
    # -----------------------------------------

    audit.complete_execution(context)

except Exception as ex:

    audit.log_error(
        context,
        component="Pipeline",
        event="Pipeline Failed",
        message=str(ex)
    )

    audit.fail_execution(
        context,
        ex
    )

    raise