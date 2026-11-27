from enum import Enum


class PipelineStatus(Enum):
    """
    Standard execution statuses used across the Pipeline Framework.
    """

    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    WARNING = "WARNING"
    SKIPPED = "SKIPPED"