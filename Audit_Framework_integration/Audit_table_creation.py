# Databricks notebook source
# MAGIC %sql
# MAGIC -- Cell 1
# MAGIC CREATE TABLE IF NOT EXISTS brickbuilder.audit.pipeline_execution_audit
# MAGIC (
# MAGIC     execution_id     STRING,
# MAGIC     job_id           STRING,
# MAGIC     task_key         STRING,
# MAGIC     pipeline_name    STRING,
# MAGIC     layer            STRING,
# MAGIC     source_system    STRING,
# MAGIC     source_path      STRING,
# MAGIC     source_file      STRING,
# MAGIC     source_sheet     STRING,
# MAGIC     target_catalog   STRING,
# MAGIC     target_schema    STRING,
# MAGIC     target_table     STRING,
# MAGIC     status           STRING,
# MAGIC     start_time       TIMESTAMP,
# MAGIC     end_time         TIMESTAMP,
# MAGIC     duration_seconds DOUBLE,
# MAGIC     records_read     BIGINT,
# MAGIC     records_written  BIGINT,
# MAGIC     records_rejected BIGINT,
# MAGIC     error_type       STRING,
# MAGIC     error_message    STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 2
# MAGIC CREATE TABLE IF NOT EXISTS brickbuilder.audit.pipeline_execution_logs
# MAGIC (
# MAGIC     execution_id STRING,
# MAGIC     log_time     TIMESTAMP,
# MAGIC     log_level    STRING,
# MAGIC     component    STRING,
# MAGIC     event        STRING,
# MAGIC     message      STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# Cell 3 — Verify
display(spark.sql("SHOW TABLES IN brickbuilder.audit"))

# COMMAND ----------

# DBTITLE 1,Cell 4 — Test framework import
# Test framework import

import sys

# Resolve Project Orion root so `pipeline_framework` imports work in the
# Git folder, in DAB deployments, and in the original workspace folder.
import os as _os
import glob as _glob


def _find_project_root():
    _candidates = []
    try:
        _candidates.append(
            _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))
        )
    except NameError:
        pass
    _candidates += [
        "/Workspace/Users/shrinath.petkar@gmail.com/project-orion-Individual",
        "/Workspace/Users/shrinath.petkar@gmail.com/orion_proj",
    ]
    _candidates += sorted(
        _glob.glob("/Workspace/Users/*/.bundle/*/*/files")
    )
    for _root in _candidates:
        if _os.path.isdir(_os.path.join(_root, "pipeline_framework")):
            return _root
    raise FileNotFoundError(
        "Project Orion root not found "
        "(expected a folder containing pipeline_framework)"
    )


ORION_PROJECT_ROOT = _find_project_root()
sys.path.insert(0, ORION_PROJECT_ROOT)

try:
    from pipeline_framework.context.pipeline_context import PipelineContext
    from pipeline_framework.enums.pipeline_status import PipelineStatus
    from pipeline_framework.enums.log_level import LogLevel
    from pipeline_framework.managers.audit_manager import AuditManager

    print("✅ All framework imports successful")
    print(f"   PipelineContext  : {PipelineContext}")
    print(f"   PipelineStatus   : {PipelineStatus}")
    print(f"   LogLevel         : {LogLevel}")
    print(f"   AuditManager     : {AuditManager}")

except Exception as e:
    print(f"❌ Import failed : {str(e)}")

# COMMAND ----------

# Test framework end to end

# ── Setup ─────────────────────────────────────────────────
AUDIT_TABLE = "brickbuilder.audit.pipeline_execution_audit"
LOG_TABLE   = "brickbuilder.audit.pipeline_execution_logs"

# ── Initialize ────────────────────────────────────────────
context = PipelineContext()
manager = AuditManager(
    spark       = spark,
    audit_table = AUDIT_TABLE,
    log_table   = LOG_TABLE
)

# ── Fill Context ──────────────────────────────────────────
context.pipeline_name  = "Project_Orion_Bronze"
context.layer          = "bronze"
context.source_system  = "csv"
context.source_path    = "/Volumes/brickbuilder/bronze/raw/pipeline_config/csv_sheets"
context.source_file    = "lms_quiz_assessment"
context.source_sheet   = "Ayan_Quiz Assessment Data"
context.target_catalog = "brickbuilder"
context.target_schema  = "bronze"
context.target_table   = "lms_quiz_assessment"

try:
    # Step 1 — Start execution
    manager.start_execution(context)
    print("✅ Execution started")

    # Step 2 — Log some steps
    manager.log_info(
        context   = context,
        event     = "INGESTION_STARTED",
        message   = "Reading CSV file for lms_quiz_assessment",
        component = "ExcelIngester"
    )
    print("✅ Info log written")

    # Step 3 — Simulate ingestion
    context.records_read     = 105
    context.records_written  = 105
    context.records_rejected = 0

    manager.log_info(
        context   = context,
        event     = "INGESTION_COMPLETE",
        message   = "105 rows ingested successfully",
        component = "ExcelIngester"
    )

    # Step 4 — Complete execution
    manager.complete_execution(context)
    print("✅ Execution completed")

except Exception as e:
    manager.fail_execution(context, e)
    print(f"❌ Execution failed : {str(e)}")

# ── Verify ────────────────────────────────────────────────
print("\n📋 Audit Table:")
display(spark.read.table(AUDIT_TABLE))

print("\n📋 Log Table:")
display(spark.read.table(LOG_TABLE))