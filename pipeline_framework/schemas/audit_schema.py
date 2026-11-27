from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    LongType,
    DoubleType
)

AUDIT_SCHEMA = StructType([

    # ---------------- Execution ----------------
    StructField("execution_id", StringType(), False),
    StructField("job_id", StringType(), True),
    StructField("task_key", StringType(), True),

    # ---------------- Pipeline -----------------
    StructField("pipeline_name", StringType(), False),
    StructField("layer", StringType(), False),

    # ---------------- Source -------------------
    StructField("source_system", StringType(), True),
    StructField("source_path", StringType(), True),
    StructField("source_file", StringType(), True),
    StructField("source_sheet", StringType(), True),

    # ---------------- Target -------------------
    StructField("target_catalog", StringType(), True),
    StructField("target_schema", StringType(), True),
    StructField("target_table", StringType(), True),

    # ---------------- Execution Status ---------
    StructField("status", StringType(), False),

    # ---------------- Timing -------------------
    StructField("start_time", TimestampType(), False),
    StructField("end_time", TimestampType(), True),
    StructField("duration_seconds", DoubleType(), True),

    # ---------------- Metrics ------------------
    StructField("records_read", LongType(), True),
    StructField("records_written", LongType(), True),
    StructField("records_rejected", LongType(), True),

    # ---------------- Error --------------------
    StructField("error_type", StringType(), True),
    StructField("error_message", StringType(), True)

])