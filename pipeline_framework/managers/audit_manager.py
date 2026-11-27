from datetime import datetime
from delta.tables import DeltaTable
from pyspark.sql.functions import col, lit
import uuid
import sys
from delta.tables import DeltaTable
from pyspark.sql.functions import lit
sys.path.insert(
    0,
    "/Workspace/DG_Audit_works"
)
from pipeline_framework.enums.pipeline_status import PipelineStatus
from pipeline_framework.enums.log_level import LogLevel
from pipeline_framework.schemas.audit_schema import AUDIT_SCHEMA
from pipeline_framework.schemas.log_schema import LOG_SCHEMA

class AuditManager:
    """
    Handles audit lifecycle for pipeline executions.
    """

    def __init__(
        self,
        spark,
        audit_table:str,
        log_table:str,
    ):
        """
        Initialize Audit Manager.

        Parameters
        ----------
        spark : SparkSession
            Active Spark session.

        audit_table : str
            Fully qualified audit table name.

        log_table : str
            Fully qualified log table name.
        """

        self.spark = spark
        self.audit_table = audit_table
        self.log_table = log_table

#---------------- Private methods ----------------------
    def _build_log_record(self,context,level,component,event,message):
        """
        Build a pipeline log record.
        """

        return {

            "execution_id": context.execution_id,

            "log_time": datetime.now(),

            "log_level": level.value,

            "component": component,

            "event": event,

            "message": message

        }
    def _initialize_execution_context(self, context):
        """
        Initialize execution-related fields.
        """

        if context.execution_id is None:
            context.execution_id = str(uuid.uuid4())

        context.start_time = datetime.now()

        context.status = PipelineStatus.RUNNING

    def _insert_audit_record(self, audit_record):
        """
        Insert a new audit record into the audit table.
        """

        audit_df = self.spark.createDataFrame(
                [audit_record],
                schema=AUDIT_SCHEMA
            )

        (
            audit_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(self.audit_table)
        )

        

    def _insert_log_record(self, log_record):
        """
        Insert a log record into the log table.
        """

        log_df = self.spark.createDataFrame(
            [log_record],
            schema=LOG_SCHEMA
        )

        (
            log_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(self.log_table)
        )
    
    def _build_audit_record(self, context):
        """
        Build an audit record dictionary from the PipelineContext.
        """

        return {
            # Execution Information
            "execution_id": context.execution_id,
            "job_id": context.job_id,
            "task_key": context.task_key,

            # Pipeline Information
            "pipeline_name": context.pipeline_name,
            "layer": context.layer,

            # Source Information
            "source_system": context.source_system,
            "source_path": context.source_path,
            "source_file": context.source_file,
            "source_sheet": context.source_sheet,

            # Target Information
            "target_catalog": context.target_catalog,
            "target_schema": context.target_schema,
            "target_table": context.target_table,

            # Execution Status
            "status": context.status.value,

            # Time Information
            "start_time": context.start_time,
            "end_time": context.end_time,
            "duration_seconds": context.duration_seconds,

            # Metrics
            "records_read": context.records_read,
            "records_written": context.records_written,
            "records_rejected": context.records_rejected,

            # Error Information
            "error_type": context.error_type,
            "error_message": context.error_message,
        }

    def _build_update_values(self, audit_record):
        """
        Build update values for an existing audit record.

        Parameters
        ----------
        audit_record : dict

        Returns
        -------
        dict
        """

        return {
        "status": lit(audit_record["status"]),
        "end_time": lit(audit_record["end_time"]),
        "duration_seconds": lit(audit_record["duration_seconds"]),
        "records_read": lit(audit_record["records_read"]),
        "records_written": lit(audit_record["records_written"]),
        "records_rejected": lit(audit_record["records_rejected"]),
        "error_type": lit(audit_record["error_type"]),
        "error_message": lit(audit_record["error_message"])
    }
        
    def _update_audit_record(self, audit_record):
        """
        Update an existing audit record.
        """

        if not audit_record["execution_id"]:
            raise ValueError(
                "Execution ID is required to update the audit record."
            )

        delta_table = DeltaTable.forName(
            self.spark,
            self.audit_table
        )

        update_values = self._build_update_values(audit_record)

        delta_table.update(
            condition=col("execution_id") == lit(audit_record["execution_id"]),
            set=update_values
        )
    
    def _finalize_execution_context(
        self,
        context,
        status
    ):
        """
        Finalize execution details.
        """

        context.end_time = datetime.now()

        context.duration_seconds = int(
            (context.end_time - context.start_time).total_seconds()
        )

        context.status = status
#-------------- Public Methods---------------------------
    def fail_execution(
        self,
        context,
        exception
    ):
        """
        Complete a failed pipeline execution.

        Parameters
        ----------
        context : PipelineContext

        exception : Exception
            Exception raised during pipeline execution.
        """

        # Store exception details
        context.error_type = type(exception).__name__
        context.error_message = str(exception)

        # Finalize execution
        self._finalize_execution_context(
            context,
            PipelineStatus.FAILED
        )

        # Build audit record
        audit_record = self._build_audit_record(context)

        # Update audit table
        self._update_audit_record(audit_record)

    def log_info(self,context,event,message,component="Pipeline"):
        """
        Log an informational message.
        """

        log_record = self._build_log_record(
            context=context,
            level=LogLevel.INFO,
            component=component,
            event=event,
            message=message
        )
        self._insert_log_record(log_record)


    def log_warning(self,context,event,message,component="Pipeline"):
        """
        Log a warning message.
        """

        log_record = self._build_log_record(
            context=context,
            level=LogLevel.WARNING,
            component=component,
            event=event,
            message=message
        )
        self._insert_log_record(log_record)


    def log_error(self,context,event,message,component="Pipeline"):
        """
        Log an error message.
        """

        log_record = self._build_log_record(
            context=context,
            level=LogLevel.ERROR,
            component=component,
            event=event,
            message=message
        )

        self._insert_log_record(log_record)

    def start_execution(self, context):
        """
        Start a new pipeline execution.
        """

        self._initialize_execution_context(context)

        audit_record = self._build_audit_record(context) 

        self._insert_audit_record(audit_record)


    def complete_execution(self, context):
        """
        Complete a successful pipeline execution.
        """

        self._finalize_execution_context(
            context,
            PipelineStatus.SUCCESS
        )

        audit_record = self._build_audit_record(context)

        self._update_audit_record(audit_record)
        