# Databricks notebook source
# MAGIC %md
# MAGIC ###Common Notebook for all Dimension and Fact Tables

# COMMAND ----------

# DBTITLE 1,Cell 2
# ============================================================
# Imports
# ============================================================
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

from datetime import datetime
from pipeline_framework.context.pipeline_context import PipelineContext
from pipeline_framework.managers.audit_manager import AuditManager

from pipeline_framework.enums.pipeline_status import PipelineStatus
from pipeline_framework.enums.log_level import LogLevel
from pyspark.sql import Window
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# COMMAND ----------

AUDIT_TABLE = "brickbuilder.audit.pipeline_execution_audit"
LOG_TABLE = "brickbuilder.audit.pipeline_execution_logs"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Audit Helper Class

# COMMAND ----------

class AuditHelper:

    def __init__(self, spark, audit_table, log_table):
        self.audit_manager = AuditManager(
            spark=spark,
            audit_table=audit_table,
            log_table=log_table
        )
        self.context = None
        self.component = None

    # ----------------------------------------------------------
    # Context Initialization
    # ----------------------------------------------------------

    def initialize_context(self, component=None, **kwargs):
        """
        Initialize PipelineContext using AuditManager.
        """
        self.context =PipelineContext()
        for key, value in kwargs.items():
            if hasattr(self.context, key):
                setattr(self.context, key, value)

        self.component = component

        return self.context
    def _validate_context(self):
        if self.context is None:
            raise ValueError(
                "Pipeline context is not initialized. Call initialize_context() first."
            )
# ----------------------------------------------------------
# Pipeline execution for centralized audit
# ----------------------------------------------------------


    def execute_pipeline(
    self,
    component,
    pipeline_name,
    layer,
    source_system,
    source_path,
    source_file,
    source_sheet,
    target_catalog,
    target_schema,
    target_table,
    pipeline_function
):
        """
        Execute a pipeline with centralized audit handling.
        """

        # -------------------------
        # Initialize Context
        # -------------------------

        self.initialize_context(
            component=component,
            pipeline_name=pipeline_name,
            layer=layer,
            source_system=source_system,
            source_path=source_path,
            source_file=source_file,
            source_sheet=source_sheet,
            target_catalog=target_catalog,
            target_schema=target_schema,
            target_table=target_table
        )

        self.start()

        self.info(
            event="Pipeline Started",
            message=f"{pipeline_name} execution started."
        )

        try:

            metrics = pipeline_function()

            if metrics:

                self.set_records_read(
                    metrics.get("records_read", 0)
                )

                self.set_records_written(
                    metrics.get("records_written", 0)
                )

                self.set_records_rejected(
                    metrics.get("records_rejected", 0)
                )

            self.complete()

            self.info(
                event="Pipeline Completed",
                message=f"{pipeline_name} completed successfully."
            )

        except Exception as e:

            self.error(
                event="Pipeline Failed",
                message=str(e)
            )

            self.fail(e)

            raise
    # ----------------------------------------------------------
    # Execution
    # ----------------------------------------------------------

    def start(self):
        self.audit_manager.start_execution(self.context)

    def complete(self):
        self.audit_manager.complete_execution(self.context)

    def fail(self, exception):
        self.audit_manager.fail_execution(self.context, exception)

    # ----------------------------------------------------------
    # Logging
    # ----------------------------------------------------------

    def info(self, event, message):
        self.audit_manager.log_info(
            self.context,
            event,
            message,
            self.component
        )

    def warning(self, event, message):
        self.audit_manager.log_warning(
            self.context,
            event,
            message,
            self.component
        )

    def error(self, event, message):
        self.audit_manager.log_error(
            self.context,
            event,
            message,
            self.component
        )

    # ----------------------------------------------------------
    # Metrics
    # ----------------------------------------------------------

    def set_records_read(self, count):
        self.context.records_read = count

    def set_records_written(self, count):
        self.context.records_written = count

    def set_records_rejected(self, count):
        self.context.records_rejected = count

# COMMAND ----------

# MAGIC %md
# MAGIC ####Logs

# COMMAND ----------

# ============================================================
# Logger Class
# ============================================================

class Logger:
    """
    Logger Utility Class

    Purpose:
        Provides a common logging framework for all Gold Layer
        notebooks. Every Dimension and Fact notebook will use
        this class to generate consistent execution logs.

    Methods:
        info(message)
        warning(message)
        error(message)
    """

    def __init__(self, table_name):

        self.table_name = table_name

    def _log(self, level, message):

        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        print(
            f"[{timestamp}] [{level}] [{self.table_name}] {message}"
        )

    def info(self, message):

        self._log("INFO", message)

    def warning(self, message):

        self._log("WARNING", message)

    def error(self, message):

        self._log("ERROR", message)

# COMMAND ----------

# MAGIC %md
# MAGIC ####Validations

# COMMAND ----------

# ============================================================
# Validation Class
# ============================================================

class Validation:
    """
    Validation Utility Class

    Purpose:
        Performs common data quality validations before loading
        Gold Dimension and Fact tables.

    Methods:
        validate_not_empty()
        validate_nulls()
        validate_duplicates()
    """

    @staticmethod
    def validate_not_empty(df, table_name):
        """
        Validate that the DataFrame is not empty.
        """

        if df.isEmpty():

            raise ValueError(
                f"{table_name} contains no records."
            )

    @staticmethod
    def validate_nulls(df, column_name):
        """
        Validate that the specified column contains no NULL values.

        Purpose:
            Ensures that mandatory columns do not contain NULL values
            before loading data into the Gold layer.
        """
        null_count = (
            df.filter(F.col(column_name).isNull())
            .count()
        )

        if null_count > 0:

            raise ValueError(
                f"Column '{column_name}' contains "
                f"{null_count} NULL values."
            )

    @staticmethod
    def validate_duplicates(df, column_name):
        """
        Validate that the specified column contains unique values.

        Purpose:
            Ensures that key columns do not contain duplicate values
            before loading data into the Gold layer.
        """
        duplicate_count = (
            df.groupBy(column_name)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        if duplicate_count > 0:

            raise ValueError(
                f"Column '{column_name}' contains "
                f"{duplicate_count} duplicate values."
            )

    @staticmethod
    def trim_string_columns(df):
        """
        Trim leading and trailing spaces from all string columns.
        """

        for col_name, data_type in df.dtypes:
            if data_type == "string":
                df = df.withColumn(
                    col_name,
                    F.trim(F.col(col_name))
                )

        return df