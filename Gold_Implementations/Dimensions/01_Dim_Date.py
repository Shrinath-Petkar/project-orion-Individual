# Databricks notebook source
# MAGIC %run "../00_Common_Utilities"

# COMMAND ----------

# MAGIC %md
# MAGIC ####Imports

# COMMAND ----------

# ============================================================
# Imports
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime, timedelta
import logging

# COMMAND ----------

# MAGIC %md
# MAGIC ####Configuration

# COMMAND ----------

# ============================================================
# Configuration
# ============================================================

# Catalog & Schema
CATALOG_NAME = "brickbuilder"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

# Gold Table Details
TABLE_NAME = "dim_date"

# Write Mode
WRITE_MODE = "overwrite"

# Date Range
start_date = "2018-01-01"
end_date   = "2030-12-31"

# COMMAND ----------

# MAGIC %md
# MAGIC ####Creating Dim_Date Class

# COMMAND ----------

# ============================================================
# Dim_Date Class
# ============================================================

class DimDate:
    """
    DimDate Class

    Responsible for creating and loading the Gold Date Dimension.
    This class generates the calendar, enriches it with date
    attributes, validates the data and writes the final Delta table.
    """

    def __init__(
    self,
    start_date,
    end_date,
    catalog_name,
    schema_name,
    table_name,
    write_mode,
    logger,
    audit
):
        """
        Initialize the DimDate class.

        This constructor initializes all configuration values required
        to generate the Date Dimension, including the date range,
        target table information and logger instance.
        """

        self.start_date = start_date
        self.end_date = end_date

        self.catalog_name = catalog_name
        self.schema_name = schema_name

        self.table_name = table_name
        self.write_mode = write_mode

        self.logger = logger
        self.audit = audit
    # ============================================================
    # Generate Calender
    # ============================================================

    def generate_calendar(self):
        """
        Generate Calendar Dates.

        Purpose:
            Generate a list of calendar dates between the configured
            start and end dates.
        """

        self.logger.info("Generating calendar dates...")

        start = datetime.strptime(self.start_date, "%Y-%m-%d")
        end = datetime.strptime(self.end_date, "%Y-%m-%d")

        calendar = []

        current_date = start

        while current_date <= end:

            calendar.append((current_date.date(),))

            current_date += timedelta(days=1)

        self.logger.info(
            f"Generated {len(calendar)} calendar records."
        )
        ## for central audits
        self.audit.info(
                event="Generate Calendar",
                message="Calendar generated successfully."
            )
        return calendar
    
    # ============================================================
    # Create Spark DataFrame
    # ============================================================

    def create_dataframe(self, calendar):
        """
        Create Spark DataFrame.

        Purpose:
            Convert the generated calendar list into a Spark DataFrame.
            This DataFrame serves as the base for creating all date
            attributes required in the Date Dimension.
        """

        self.logger.info("Creating Spark DataFrame from calendar list...")

        df = spark.createDataFrame(
            calendar,
            ["full_date"]
        )

        self.logger.info(
            f"Spark DataFrame created successfully records."
        )
        self.audit.info(
                event="Create DataFrame",
                message="Calendar DataFrame created successfully."
            )
        return df
    
    # ============================================================
    # Add Date Attributes
    # ============================================================

    def add_date_attributes(self, df):
        """
        Add Date Attributes.

        Purpose:
            Enrich the calendar DataFrame with standard date attributes
            required for reporting and analytics. These attributes are
            commonly used by Fact tables to support filtering, grouping
            and time-based analysis.
        """

        self.logger.info("Adding date attributes...")

        # ============================================================
        # Calendar Key
        # ============================================================

        df = df.withColumn(
            "date_key",
            F.date_format(F.col("full_date"), "yyyyMMdd").cast("int")
        )

        # ============================================================
        # Day Attributes
        # ============================================================

        df = df.withColumn(
            "day",
            F.dayofmonth("full_date")
        )

        # ============================================================
        # Month Attributes
        # ============================================================

        df = df.withColumn(
            "month",
            F.month("full_date")
        )

        # ============================================================
        # Quarter Attributes
        # ============================================================

        df = df.withColumn(
            "quarter",
            F.quarter("full_date")
        )
        
        # ============================================================
        # Year Attributes
        # ============================================================

        df = df.withColumn(
            "year",
            F.year("full_date")
        )

        df = df.withColumn(
            "week_of_year",
            F.weekofyear("full_date")
        )

            # ============================================================
        # Month Attributes
        # ============================================================

        df = df.withColumn(
            "month_name",
            F.date_format("full_date", "MMMM")
        )

        # ============================================================
        # Day Attributes
        # ============================================================

        df = df.withColumn(
            "day_of_week",
            F.dayofweek("full_date")
        )

        df = df.withColumn(
            "day_name",
            F.date_format("full_date", "EEEE")
        )

        # ============================================================
        # Business Attributes
        # ============================================================

        df = df.withColumn(
            "is_weekend",
            F.when(
                F.dayofweek("full_date").isin(1, 7),
                True
            ).otherwise(False)
        )

        self.logger.info("Date attributes added successfully.")
        self.audit.info(
            event="Add Attributes",
            message="Date attributes added successfully."
        )
        return df
    
    # ============================================================
    # Validating the Dataframe
    # ============================================================

    def validate_dataframe(self, df):
        """
        Validate Dim_Date before loading into Gold.

        Purpose:
            Perform all data quality checks on the generated Date
            Dimension before writing it to the Gold layer.
        """

        self.logger.info("Validating Dim_Date...")

        Validation.validate_not_empty(df, self.table_name)
        Validation.validate_nulls(df, "date_key")
        Validation.validate_duplicates(df, "date_key")

        self.logger.info("Validation completed successfully.")
        self.audit.info(
            event="Validation",
            message="Dim_Date validation completed successfully."
        )
    # ============================================================
    # Write Delta Table
    # ============================================================

    def write_delta(self, df):
        """
        Write Gold Delta Table.

        Purpose:
            Write the transformed Date Dimension into the Gold layer
            as a managed Delta table.
        """

        self.logger.info(
            f"Writing Gold table : {self.table_name}"
        )

        full_table_name = (
            f"{self.catalog_name}."
            f"{self.schema_name}."
            f"{self.table_name}"
        )

        (
            df.write
            .format("delta")
            .mode(self.write_mode)
            .saveAsTable(full_table_name)
        )

        self.logger.info(
            f"Gold table '{full_table_name}' created successfully."
        )
        self.audit.info(
            event="Write Gold",
            message=f"{full_table_name} written successfully."
        )
    # ============================================================
    # ============================================================

    def process(self):
        """
        Execute the Dim_Date business logic.
        """

        self.logger.info("=" * 60)
        self.logger.info(f"Starting Gold Table Creation : {self.table_name}")
        self.logger.info("=" * 60)

        calendar = self.generate_calendar()

        df = self.create_dataframe(calendar)

        df = self.add_date_attributes(df)

        self.validate_dataframe(df)

        records_written = df.count()

        self.write_delta(df)

        return {
            "records_read": 0,
            "records_written": records_written,
            "records_rejected": 0
        }
    
    def execute(self):
        """
        Execute the Date Dimension pipeline using the
        centralized audit framework.
        """

        self.audit.execute_pipeline(

            component=self.table_name,

            pipeline_name=self.table_name,

            layer="Gold",

            source_system="Generated",

            source_path=None,

            source_file="Calendar Generator",

            source_sheet=None,

            target_catalog=self.catalog_name,

            target_schema=self.schema_name,

            target_table=self.table_name,

            pipeline_function=self.process

        )

# COMMAND ----------

# MAGIC %md
# MAGIC ####Main Execution

# COMMAND ----------

# ============================================================
# Main Execution
# ============================================================

logger = Logger(TABLE_NAME)

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

dim_date = DimDate(
    start_date=start_date,
    end_date=end_date,
    catalog_name=CATALOG_NAME,
    schema_name=GOLD_SCHEMA,
    table_name=TABLE_NAME,
    write_mode=WRITE_MODE,
    logger=logger,
    audit=audit
)

dim_date.execute()

# COMMAND ----------

# MAGIC %md
# MAGIC ####Verification Cell

# COMMAND ----------

display(
    spark.table(f"{CATALOG_NAME}.{GOLD_SCHEMA}.{TABLE_NAME}")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from brickbuilder.audit.pipeline_execution_audit where layer='Gold';

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from brickbuilder.audit.pipeline_execution_logs where component='dim_date' order by log_time asc;