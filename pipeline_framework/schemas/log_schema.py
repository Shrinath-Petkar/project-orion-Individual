from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType
)

LOG_SCHEMA = StructType([

    StructField("execution_id", StringType(), False),

    StructField("log_time", TimestampType(), False),

    StructField("log_level", StringType(), False),

    StructField("component", StringType(), True),

    StructField("event", StringType(), False),

    StructField("message", StringType(), True)

])