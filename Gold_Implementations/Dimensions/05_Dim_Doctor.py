# Databricks notebook source
# MAGIC %run "../00_Common_Utilities"

# COMMAND ----------

# ============================================================
# Imports
# ============================================================

from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F

# COMMAND ----------

# ============================================================
# Configuration
# ============================================================

CATALOG_NAME = "brickbuilder"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"
SOURCE_TABLE = "medisphere_doctor_visit"
TARGET_TABLE = "dim_doctor"
WRITE_MODE = "overwrite"

# COMMAND ----------

class DimDoctor:
    """
    Gold Layer - Doctor Dimension

    Purpose:
        Creates the Doctor Dimension from the Doctor Visit dataset
        to provide doctor-related descriptive attributes for
        business reporting and analysis.
    """

    # Constructor

    def __init__(
        self,
        catalog_name,
        silver_schema,
        gold_schema,
        source_table,
        target_table,
        write_mode,
        logger,
        audit
    ):
        """
        Initialize the DimDoctor class.

        Purpose:
            Initialize all configuration values required for
            creating the Doctor Dimension.
        """

        self.catalog_name = catalog_name
        self.silver_schema = silver_schema
        self.gold_schema = gold_schema
        self.source_table = source_table
        self.target_table = target_table
        self.write_mode = write_mode
        self.logger = logger
        self.audit = audit

    # ============================================================
    # Read Source
    # ============================================================

    def read_source(self):
        """
        Read Doctor data from the Silver layer.

        Purpose:
            Read the Doctor source table from the
            Silver layer.
        """

        self.logger.info("Reading source tables...")

        doctor_visit_df = (
            spark.table(
                f"{self.catalog_name}.{self.silver_schema}.medisphere_doctor_visit"
            )
            .select(
                "doctor_id",
                "doctor_name",
                "speciality"
            )
        )

        sample_distribution_df = (
            spark.table(
                f"{self.catalog_name}.{self.silver_schema}.medisphere_sample_distribution"
            )
            .select("doctor_id")
            .withColumn("doctor_name", F.lit(None).cast("string"))
            .withColumn("speciality", F.lit(None).cast("string"))
        )

        doctor_df = (
            doctor_visit_df
            .unionByName(sample_distribution_df)
        )
        self.audit.info(
            event="Read Source",
            message=(
                "Read medisphere_doctor_visit and "
                "medisphere_sample_distribution successfully."
            )
        )
        return doctor_df

    # ============================================================
    # Clean Doctor Data
    # ============================================================

    def clean_data(self, doctor_df):
        """
        Clean Doctor Data.

        Purpose:
            Prepare the Doctor Dimension by selecting the
            required business columns, trimming string values,
            removing NULL values and duplicate doctors.
        """

        self.logger.info("Cleaning Doctor data...")

        # ============================================================
        # Select Required Columns
        # ============================================================

        doctor_df = (
            doctor_df
            .select(
                "doctor_id",
                "doctor_name",
                "speciality"
            )
            .filter(F.col("doctor_id").isNotNull())
        )

        # ============================================================
        # Trim String Columns
        # ============================================================

        doctor_df = Validation.trim_string_columns(doctor_df)

        # ============================================================
        # Convert Text Columns to Upper Case
        # ============================================================

        doctor_df = (
            doctor_df
            .withColumn(
                "doctor_name",
                F.upper(F.col("doctor_name"))
            )
            .withColumn(
                "speciality",
                F.upper(F.col("speciality"))
            )
        )

        # ============================================================
        # Remove Duplicate Doctors
        # ============================================================

        doctor_df = doctor_df.dropDuplicates(["doctor_id"])

        self.logger.info(
            "Doctor data cleaned successfully."
        )
        self.audit.info(
            event="Clean Data",
            message="Doctor data cleaned successfully."
        )
        return doctor_df

    # ============================================================
    # Generate Doctor Surrogate Key
    # ============================================================

    def generate_surrogate_key(self, df):
        """
        Generate Doctor Surrogate Key.

        Purpose:
            Generate a sequential surrogate key for the
            Doctor Dimension.
        """

        self.logger.info(
            "Generating Doctor surrogate key..."
        )

        window_spec = Window.orderBy("doctor_id")

        df = df.withColumn(
            "doctor_key",
            F.row_number().over(window_spec)
        )

        df = df.select(
            "doctor_key",
            "doctor_id",
            "doctor_name",
            "speciality"
        )

        self.logger.info(
            "Doctor surrogate key generated successfully."
        )
        self.audit.info(
            event="Generate Surrogate Key",
            message="Doctor surrogate keys generated successfully."
        )
        return df

    # ============================================================
    # Validate Doctor Dimension
    # ============================================================

    def validate_dataframe(self, df):
        """
        Validate Doctor Dimension.

        Purpose:
            Perform data quality checks before loading the
            Doctor Dimension into the Gold layer.
        """

        self.logger.info("Validating Doctor Dimension...")

        Validation.validate_not_empty(
            df,
            self.target_table
        )

        Validation.validate_nulls(
            df,
            "doctor_key"
        )

        Validation.validate_duplicates(
            df,
            "doctor_key"
        )

        self.logger.info(
            "Doctor Dimension validation successful."
        )
        self.audit.info(
            event="Validation",
            message="Doctor Dimension validation completed successfully."
        )
    # ============================================================
    # Write Gold Table
    # ============================================================

    def write_delta(self, df):
        """
        Write Doctor Dimension to Gold Layer.

        Purpose:
            Write the validated Doctor Dimension into the
            Gold layer as a managed Delta table.
        """

        self.logger.info(
            f"Writing Gold table : {self.target_table}"
        )

        full_table_name = (
            f"{self.catalog_name}."
            f"{self.gold_schema}."
            f"{self.target_table}"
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
    # Process ETL Pipeline
    # ============================================================

    def process(self):
        """
        Execute the Doctor Dimension ETL pipeline.

        Purpose:
            Orchestrate reading, transformation, validation
            and loading of Doctor data into the Gold layer.
        """

        self.logger.info("=" * 60)
        self.logger.info(
            f"Starting Gold Table Creation : {self.target_table}"
        )
        self.logger.info("=" * 60)

        doctor_df = self.read_source()

        records_read = doctor_df.count()

        doctor_df = self.clean_data(
            doctor_df
        )

        doctor_df = self.generate_surrogate_key(
            doctor_df
        )

        self.validate_dataframe(
            doctor_df
        )

        records_written = doctor_df.count()

        self.write_delta(
            doctor_df
        )

        return {
            "records_read": records_read,
            "records_written": records_written,
            "records_rejected": 0
        }

        # ============================================================
        # Execute ETL Pipeline
        # ============================================================

    def execute(self):
        """
        Execute the Doctor Dimension pipeline using the
        centralized audit framework.
        """

        self.audit.execute_pipeline(

            component=self.target_table,

            pipeline_name=self.target_table,

            layer="Gold",

            source_system="Silver",

            source_path=None,

            source_file=self.source_table,

            source_sheet=None,

            target_catalog=self.catalog_name,

            target_schema=self.gold_schema,

            target_table=self.target_table,

            pipeline_function=self.process

        )

# COMMAND ----------

# ============================================================
# Initialize Logger
# ============================================================

logger = Logger("dim_doctor")

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

dim_doctor = DimDoctor(
    catalog_name=CATALOG_NAME,
    silver_schema=SILVER_SCHEMA,
    gold_schema=GOLD_SCHEMA,
    source_table=SOURCE_TABLE,
    target_table=TARGET_TABLE,
    write_mode=WRITE_MODE,
    logger=logger,
    audit=audit
)

dim_doctor.execute()

# COMMAND ----------

display(
    spark.table(
        f"{CATALOG_NAME}.{GOLD_SCHEMA}.{TARGET_TABLE}"
    )
)

# #### Note:
# # The Sample Distribution table contains doctor IDs (D101–D149) that are not
# # available in the Doctor Visit table. Since Dim_Doctor was initially created
# # using only the Doctor Visit data, these doctor IDs were missing, causing NULL
# # doctor_key values in Fact_Sample_Distribution.
# #
# # To resolve this, included the missing doctor IDs from the Sample Distribution
# # table in Dim_Doctor. As no doctor_name or speciality is available for these
# # IDs in the source data, those columns are kept as NULL.

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from brickbuilder.audit.pipeline_execution_audit where layer = 'Gold';

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_logs where component='dim_doctor' order by log_time asc;