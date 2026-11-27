import sys
sys.path.insert(
    0,
    "/Workspace/DG_Audit_works"
)
from pipeline_framework.enums.pipeline_status import PipelineStatus
from datetime import datetime



class PipelineContext:
    """
    Shared execution context used across all pipeline layers.

    Developers update this object during pipeline execution.
    AuditManager reads this object to populate audit tables.
    """

    def __init__(self):

        # ==========================================
        # Execution Details (Framework Managed)
        # ==========================================
        self.execution_id = None
        self.job_id = None
        self.task_key = None

        self.start_time = None
        self.duration_seconds = None
        self.end_time = None

        self.status = PipelineStatus.RUNNING

        # Pipeline Details (Developer Managed)

        self.pipeline_name = None
        self.layer = None

        # ==========================================
        # Source Details
        # ==========================================
        self.source_system = None
        self.source_path = None
        self.source_file = None
        self.source_sheet = None

        # ==========================================
        # Target Details
        # ==========================================
        self.target_catalog = None
        self.target_schema = None
        self.target_table = None

        # ==========================================
        # Processing Metrics
        # ==========================================
        self.records_read = 0
        self.records_written = 0
        self.records_rejected = 0

        # ==========================================
        # Error Details
        # ==========================================
        self.error_type = None
        self.error_message = None