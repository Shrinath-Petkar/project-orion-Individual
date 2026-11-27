# Databricks notebook source
# MAGIC %run "../00_Common_Utilities"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

# ==========================================
# Configuration
# ==========================================

CATALOG_NAME = "brickbuilder"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"
SOURCE_TABLE = f"{CATALOG_NAME}.{SILVER_SCHEMA}.medisphere_sample_distribution"
TARGET_TABLE = f"{CATALOG_NAME}.{GOLD_SCHEMA}.fact_sample_distribution"
WRITE_MODE = "overwrite"

# COMMAND ----------

class FactSampleDistribution:
    """
    Gold Layer - Fact Sample Distribution

    Purpose:
        Creates the Fact Sample Distribution table by
        mapping Doctor and Brand dimensions and calculating
        sample balance.
    """

    def __init__(self,audit):
        """
        Initializes the FactSampleDistribution class by configuring
        catalog details, source and target tables, write mode,
        logger, and other required instance variables.
        """

        self.logger = Logger("Fact_Sample_Distribution")

        self.catalog_name = CATALOG_NAME
        self.silver_schema = SILVER_SCHEMA
        self.gold_schema = GOLD_SCHEMA

        self.source_table = "medisphere_sample_distribution"
        self.target_table = "fact_sample_distribution"
        self.audit = audit
        self.write_mode = WRITE_MODE

        self.logger.info(
            "Fact Sample Distribution Initialization Completed"
        )

    # ============================================================
    # Read Source
    # ============================================================

    def read_source(self):
        """
        Reads the Sample Distribution transactional data from the
        Silver layer and stores it in a DataFrame for further
        processing.
        """

        self.logger.info(
            f"Reading Source Table : {self.catalog_name}.{self.silver_schema}.{self.source_table}"
        )

        self.df = spark.table(
            f"{self.catalog_name}.{self.silver_schema}.{self.source_table}"
        )
        
        self.logger.info(
            f"Successfully Read {self.df.count()} Records"
        )
        self.audit.info(
        event="Read Source",
        message=f"Read {self.df.count()} records from source."
        )
     # ============================================================
    # Read Dimension Tables
    # ============================================================

    def read_dimensions(self):
        """
        Reads the required Gold Dimension tables including
        Doctor and Brand, which are used to replace business
        keys with surrogate keys.
        """
        self.logger.info(
            "Reading Gold Dimension Tables"
        )

        self.dim_doctor = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_doctor"
        )

        self.dim_brand = spark.table(
            f"{self.catalog_name}.{self.gold_schema}.dim_brand"
        )

        self.logger.info(
            "Dimension Tables Loaded Successfully"
        )
        self.audit.info(
            event="Read Dimensions",
            message="Dimension tables loaded successfully."
        )

    # ============================================================
    # Lookup Dimension Keys
    # ============================================================

    def lookup_dimension_keys(self):
        """
        Performs lookups against the Doctor and Brand
        Dimension tables to replace business keys with
        their corresponding surrogate keys.
        """
        self.logger.info(
            "Looking up Dimension Keys"
        )

        self.df = (
            self.df

            .withColumn(
                "doctor_id",
                F.trim(F.col("doctor_id"))
            )

            .withColumn(
                "brand",
                F.upper(F.trim(F.col("brand")))
            )
        )

        doctor_dim = (
            self.dim_doctor
            .select(
                "doctor_id",
                "doctor_key"
            )
        )

        brand_dim = (
            self.dim_brand
            .select(
                "brand",
                "brand_key"
            )
        )

        self.df = (
            self.df

            .join(
                F.broadcast(doctor_dim),
                "doctor_id",
                "left"
            )

            .join(
                F.broadcast(brand_dim),
                "brand",
                "left"
            )
        )

        self.logger.info(
            "Dimension Lookup Completed"
        )
        self.audit.info(
            event="Lookup Dimensions",
            message="Doctor and Brand dimension lookup completed."
        )
    # ============================================================
    # Transform Fact Data
    # ============================================================

    def transform(self):
        """
        Transforms the source data by selecting the required
        fact columns and preparing the final schema for the
        Fact Sample Distribution table.
        """
        self.logger.info(
            "Transforming Fact Sample Distribution Data"
        )

        self.df = (

            self.df

            .select(
                "distribution_id",
                "doctor_key",
                "brand_key",
                "samples_allocated",
                "samples_distributed",
                "balance"
            )

        )

        self.logger.info(
            "Transformation Completed Successfully"
        )
        self.audit.info(
            event="Transformation",
            message="Fact Sample Distribution transformed successfully."
        )
    # ============================================================
    # Validate Fact Data
    # ============================================================

    def validate_dataframe(self):
        """
        Validates the transformed DataFrame by checking for
        empty datasets, null surrogate keys, and duplicate
        distribution records before loading into the Gold layer.
        """
        self.logger.info(
            "Validating Fact Data"
        )

        Validation.validate_not_empty(
            self.df,
            self.target_table
        )

        Validation.validate_nulls(
            self.df,
            "doctor_key"
        )

        Validation.validate_nulls(
            self.df,
            "brand_key"
        )

        Validation.validate_duplicates(
            self.df,
            "distribution_id"
        )

        self.logger.info(
            "Validation Completed Successfully"
        )
        self.audit.info(
            event="Validation",
            message="Fact Sample Distribution validation completed."
        )
    # ============================================================
    # Write Gold Table
    # ============================================================

    def write_delta(self):
        """
        Writes the validated Fact Sample Distribution DataFrame
        to the Gold Delta table using the configured write mode.
        """
        self.logger.info(
            f"Writing Data to {self.catalog_name}.{self.gold_schema}.{self.target_table}"
        )

        (
            self.df.write
            .format("delta")
            .mode(self.write_mode)
            .saveAsTable(
                f"{self.catalog_name}.{self.gold_schema}.{self.target_table}"
            )
        )

        self.logger.info(
            "Fact Table Created Successfully"
        )
        self.audit.info(
            event="Write Gold",
            message=f"{self.target_table} loaded successfully."
        )
        # ============================================================
    # Execute ETL Pipeline
    # ============================================================

    def process(self):

        self.logger.info("=" * 60)
        self.logger.info(
            f"Starting Gold Table Creation : {self.target_table}"
        )
        self.logger.info("=" * 60)

        self.read_source()

        records_read = self.df.count()

        self.read_dimensions()

        self.lookup_dimension_keys()

        self.transform()

        self.validate_dataframe()

        records_written = self.df.count()

        self.write_delta()

        self.logger.info("=" * 60)
        self.logger.info(
            f"{self.target_table} created successfully."
        )
        self.logger.info("=" * 60)

        return {
            "records_read": records_read,
            "records_written": records_written,
            "records_rejected": 0
        }
    
    def execute(self):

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
# Main Execution
# ============================================================

logger = Logger("fact_sample_distribution")

audit = AuditHelper(
    spark=spark,
    audit_table=AUDIT_TABLE,
    log_table=LOG_TABLE
)

fact_sample_distribution = FactSampleDistribution(
    audit=audit
)

fact_sample_distribution.execute()

# COMMAND ----------

# display(
#     spark.table(f"{CATALOG_NAME}.{GOLD_SCHEMA}.fact_sample_distribution")
# )

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_audit where layer = 'Gold';

# COMMAND ----------

# %sql
# select * from brickbuilder.audit.pipeline_execution_logs where component='fact_sample_distribution';