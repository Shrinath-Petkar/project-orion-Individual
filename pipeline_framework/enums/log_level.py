from enum import Enum


class LogLevel(Enum):
    """
    Standard log levels used across the Pipeline Framework.
    """

    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    DEBUG = "DEBUG"